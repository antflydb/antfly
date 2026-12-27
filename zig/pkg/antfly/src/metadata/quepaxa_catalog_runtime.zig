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

//! Metadata process runtime for an explicitly provisioned QuePaxa catalog.
const std = @import("std");
const httpx = @import("httpx");
const fs = @import("antfly_runtime_fs").fs_paths;
const time = @import("antfly_platform").time;
const PeerListener = @import("../quepaxa/httpx_runtime.zig").Runtime;
const auth = @import("../api/internal_service_auth.zig");
const routes = @import("http_server.zig");
const lifecycle = @import("../common/runtime_lifecycle.zig");
const hosted = @import("quepaxa_catalog_host.zig");
const ranked = @import("quepaxa_ranked_sql.zig");
const successor_reconciliation = @import("quepaxa_successor_reconciliation.zig");
const catalog_http = @import("quepaxa_catalog_http.zig");
const schema_coordinator = @import("schema_validation/coordinator.zig");
const replica_root = @import("../replication/replica_root.zig");

/// Both metadata process modes hold the same lock for the configured root.
/// Keep the lock beside the root so an empty QuePaxa directory can enroll.
pub fn lockMetadataRoot(a: std.mem.Allocator, io: std.Io, root: []const u8, engine: enum { raft, quepaxa }) !std.Io.File {
    const canonical = std.Io.Dir.cwd().realPathFileAlloc(io, root, a) catch |err| switch (err) {
        error.FileNotFound => null,
        else => return err,
    };
    defer if (canonical) |path| a.free(path);
    const lock_root = canonical orelse root;
    const parent_path = std.fs.path.dirname(lock_root) orelse ".";
    try fs.createDirPathPortable(io, parent_path);
    const parent = try std.Io.Dir.cwd().openDir(io, parent_path, .{});
    defer parent.close(io);
    const name = std.fs.path.basename(lock_root);
    const lock_name = try std.fmt.allocPrint(a, "{s}.metadata-runtime.lock", .{name});
    defer a.free(lock_name);
    const lock = parent.createFile(io, lock_name, .{ .truncate = false, .lock = .exclusive, .lock_nonblocking = true }) catch |err| switch (err) {
        error.WouldBlock => return error.MetadataRootAlreadyOpen,
        else => return err,
    };
    errdefer lock.close(io);
    if (engine == .raft) {
        const replica_dir = parent.openDir(io, name, .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return lock,
            else => return err,
        };
        defer replica_dir.close(io);
        if (try replica_root.hasEnrollment(io, replica_dir)) return error.QuePaxaCatalogRoot;
    }
    return lock;
}

pub const RestorePort = struct {
    native_recovery: @import("query_population_job.zig").Port,
    ptr: *anyopaque,
    register: *const fn (*anyopaque, *httpx.Server) anyerror!void,
    update: *const fn (*anyopaque, ?@import("job_state.zig").WorkToken) anyerror!void,
    available: *const fn (*anyopaque) bool,
};

pub const ServiceAuth = struct {
    primary: auth.Config,
    verification_secret: ?[]const u8 = null,
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,

    restore: ?RestorePort = null,
    secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore = null,

    fn enforce(self: *ServiceAuth, ctx: *httpx.Context, next: *httpx.Next) !httpx.Response {
        const path = ctx.request.uri.path;
        if (ctx.request.method == .GET and (std.mem.eql(u8, path, "/healthz") or std.mem.eql(u8, path, "/readyz"))) return next.call(ctx);
        if (self.restore) |restore| {
            const public_routes = @import("../api/http_routes.zig");
            // The public handlers authorize the caller. Any voter can
            // execute the scope CAS without owning the restore scheduler.
            if (public_routes.isSecretCatalogPath(path)) return next.call(ctx);
            const schema_rewrite = (ctx.request.method == .PUT or ctx.request.method == .PATCH) and
                public_routes.isPublicTableSchemaPath(path) and
                std.mem.eql(u8, ctx.request.uri.query orelse "", "rewrite=true");
            const transaction_status = ctx.request.method == .GET and public_routes.isTransactionStatusPath(path);
            if (transaction_status or public_routes.isPrivacyControlPath(path) or schema_rewrite or public_routes.isRestoreWorkerPath(path) or public_routes.isAgentCatalogPath(path)) {
                if (!restore.available(restore.ptr)) {
                    const common = @import("antfly_local_sources").common_http_http_common;
                    if (public_routes.isPrivacyControlPath(path)) {
                        // No handler ran. The gateway can safely try another
                        // voter even for a non-idempotent scan submission.
                        try ctx.setHeader(common.metadata_mutation_not_admitted_header, common.metadata_mutation_not_admitted_value);
                    } else try ctx.setHeader("Retry-After", "1");
                    try ctx.setHeader(common.metadata_not_leader_header, common.metadata_not_leader_value);
                    return ctx.status(503).json(.{ .@"error" = "metadata worker unavailable" });
                }
                // The mounted handler checks service auth for privacy and user auth for public routes.
                return next.call(ctx) catch |err| {
                    if (!public_routes.isPublicRestorePath(path) or
                        !@import("authority.zig").retryRestoreRead(ctx.request.method == .GET, catalog_http.readAvailabilityError(err))) return err;
                    try ctx.setHeader("Retry-After", "1");
                    return ctx.status(503).json(.{ .@"error" = "metadata authority unavailable" });
                };
            }
        }
        var token: ?[]const u8 = null;
        for (ctx.request.headers.iterator()) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, auth.header_name)) continue;
            if (token != null) return ctx.status(403).text("authenticated service required");
            token = header.value;
        }
        const bytes = token orelse {
            // Older data clients did not sign this GET. Preserve their
            // unsupported-route response so they can use the legacy adapter.
            if (ctx.request.method == .GET and std.mem.eql(u8, path, @import("http_routes.zig").Routes.routing_snapshot))
                return ctx.status(404).text("routing snapshot unavailable");
            return ctx.status(403).text("authenticated service required");
        };
        const now: i64 = @intCast(@divFloor(time.realtimeNs(), std.time.ns_per_s));
        auth.verifyToken(ctx.allocator, bytes, self.primary, now) catch {
            const secondary = self.verification_secret orelse return ctx.status(403).text("authenticated service required");
            var config = self.primary;
            config.secret = secondary;
            auth.verifyToken(ctx.allocator, bytes, config, now) catch return ctx.status(403).text("authenticated service required");
        };
        return next.call(ctx);
    }
};

pub fn Server(comptime voters: usize) type {
    return struct {
        pub const Host = hosted.Host(voters);
        const Self = @This();
        pub const Address = struct { host: []const u8, port: u16 };

        alloc: std.mem.Allocator,
        host: *Host,
        admin: routes.MetadataHttpServer,
        registration: @import("node_operations.zig").RegistrationBackend,
        http_server: httpx.Server,
        admin_listener: httpx.ListenerTask,
        peer_listener: PeerListener,
        service_auth: ServiceAuth,
        ranked_gate: ?*ranked.Gate = null,
        ready: std.atomic.Value(bool) = .init(false),
        stopping: std.atomic.Value(bool) = .init(false),
        wal_recovery_required: std.atomic.Value(bool) = .init(false),
        work_coordinator: @import("quepaxa_catalog.zig").WorkCoordinator = .{},

        pub fn start(a: std.mem.Allocator, io: std.Io, host: *Host, peer: Address, admin: Address, credentials: ServiceAuth) !*Self {
            try auth.validateRuntimeConfig(credentials.primary.secret, credentials.verification_secret, credentials.primary.issuer);
            try auth.validateCredentialIsolation(credentials.primary.secret, credentials.setting_authority_secret);
            try auth.validateCredentialIsolation(credentials.verification_secret, credentials.setting_authority_secret);
            if (host.profile.runsSuccessorWorker() and (credentials.setting_authority_secret == null or credentials.setting_authority_issuer == null))
                return error.SettingAuthorityUnavailable;
            const self = try a.create(Self);
            errdefer a.destroy(self);
            const gate = if (host.profile.quorum_ranked_sql) try a.create(ranked.Gate) else null;
            errdefer if (gate) |g| a.destroy(g);
            if (gate) |g| {
                g.* = .{ .generation = host.profile.voter_generation };
                host.voter.catalog.enableRankedProtocol(g);
            }
            errdefer host.voter.catalog.ranked_sql = null;
            self.* = .{
                .ranked_gate = gate,
                .alloc = a,
                .host = host,
                .admin = routes.MetadataHttpServer.init(a, .{
                    // ServiceAuth verifies signed catalog RPCs before dispatch.
                    .internal_service_auth_capability = auth.capability(.enforce, credentials.verification_secret != null),
                    .secret_store = credentials.secret_store,
                    .setting_authority_secret = credentials.setting_authority_secret,
                    .setting_authority_issuer = credentials.setting_authority_issuer,
                }, catalog_http.adminSource(&host.voter.catalog)),
                .registration = catalog_http.nodeRegistrationBackend(&host.voter.catalog),
                .http_server = httpx.Server.initWithConfig(a, io, .{
                    .host = admin.host,
                    .port = admin.port,
                    .handler_thread_stack_size = routes.catalog_handler_stack_size,
                }),
                .admin_listener = undefined,
                .peer_listener = undefined,
                .service_auth = credentials,
            };
            errdefer self.admin.deinit();
            errdefer self.http_server.deinit();
            try self.http_server.use(httpx.Middleware.bind("catalog-internal-service-auth", &self.service_auth, ServiceAuth.enforce));
            try self.http_server.post("/internal/v1/catalog/recovery-cut", httpx.Handler.bind(self, recoveryCut));
            try self.http_server.get("/internal/v1/catalog/journal-counters", httpx.Handler.bind(self, journalCounters));
            if (gate != null) try self.http_server.post("/internal/v1/catalog/ranked-sql", httpx.Handler.bind(self, rankedControl));
            try self.http_server.get("/healthz", httpx.Handler.bind(self, health));
            try self.http_server.get("/readyz", httpx.Handler.bind(self, readiness));
            try self.admin.registerAuthoritativeRoutingReads(&self.http_server);
            try self.admin.registerCatalogCompatibilityReads(&self.http_server);
            try self.admin.registerSourceScopeCapture(&self.http_server);
            try self.admin.registerLinearizableAdminSnapshot(&self.http_server);
            try self.admin.registerProvisioningSnapshot(&self.http_server);
            try self.admin.registerRestoreStagingAuthority(&self.http_server);
            try self.admin.registerCatalogSnapshotTransfer(&self.http_server);
            try routes.MetadataHttpServer.registerNodeRegistrationBackend(&self.http_server, &self.registration);
            try self.admin.registerNodeLifecycle(&self.http_server);
            try self.admin.registerReallocation(&self.http_server);
            try self.admin.registerStoreReadiness(&self.http_server);
            try self.admin.registerStoreReporting(&self.http_server);
            try self.admin.registerSchemaProgress(&self.http_server);
            try self.admin.registerSecretRead(&self.http_server);
            try self.admin.registerSystemCatalog(&self.http_server);
            if (credentials.restore) |restore| {
                self.admin.native_recovery = restore.native_recovery;
            }
            try self.admin.registerSchemaValidation(&self.http_server);
            try self.admin.registerTableRetirement(&self.http_server);
            try self.admin.registerScopeRetirement(&self.http_server);
            try self.admin.registerCatalogPublicationChecks(&self.http_server);
            self.admin.pg_publications = catalog_http.pgPublicationPort(&host.voter.catalog);
            try self.admin.registerPgPublicationState(&self.http_server);
            self.admin.changefeed_scan = catalog_http.changefeedScan(&host.voter.catalog);
            try self.admin.registerChangefeedState(&self.http_server);
            try self.admin.registerCatalogHeads(&self.http_server);
            try self.admin.registerRuntimeTopology(&self.http_server);
            try self.admin.registerStatus(&self.http_server);
            try self.admin.registerTableLifecycleMutations(&self.http_server);
            try self.admin.registerTableDefinitionMutations(&self.http_server);
            try self.admin.registerTableTopologyMutations(&self.http_server);
            if (credentials.restore) |restore| try restore.register(restore.ptr, &self.http_server);
            self.peer_listener = try PeerListener.startBounded(a, io, host.router.executor(), peer.host, peer.port, host.voter.catalog.peer.config.max_frame_bytes);
            errdefer self.peer_listener.deinitWithTimeout(0) catch {};
            self.admin_listener = httpx.ListenerTask.init(&self.http_server);
            try self.admin_listener.start();
            return self;
        }

        pub fn activate(self: *Self) !void {
            try self.host.activate();
            self.ready.store(true, .release);
        }

        pub fn activateWithExtensionPackages(self: *Self, io: std.Io, root_path: []const u8) !void {
            try self.host.activate();
            const count = try catalog_http.syncExtensionPackageStore(&self.host.voter.catalog, io, root_path);
            if (count != 0) std.log.info("metadata synced extension package store path={s} packages={d}", .{ root_path, count });
            self.ready.store(true, .release);
        }

        pub fn baseUri(self: *Self, a: std.mem.Allocator) ![]u8 {
            const address = self.http_server.boundAddress() orelse return error.AddressNotAvailable;
            return std.fmt.allocPrint(a, "http://{f}", .{address});
        }

        pub fn runtimeFailure(self: *Self) ?anyerror {
            if (self.wal_recovery_required.load(.acquire)) return error.RecoveryRequired;
            return self.admin_listener.runtimeFailure() orelse self.peer_listener.listener.runtimeFailure();
        }

        fn maintainCatalogCheckpoint(self: *Self, root: []const u8, key: [32]u8) !void {
            self.host.voter.peer.pruneVoterSnapshotTransfers();
            switch (try self.host.recoverDiskFullCatalog(root, key)) {
                .healthy => {},
                .waiting => return,
                .reopened => {
                    std.log.info("QuePaxa disk-full catalog WAL reopened", .{});
                    return;
                },
            }
            if (try self.host.recoverLiveCatalog(root, key)) return;
            if (self.host.profile.compact_after_entries) |threshold|
                _ = try self.host.compactLiveCatalog(root, key, threshold);
        }

        pub fn stopWorkers(self: *Self) void {
            // An inner RPC can consume the group's cancellation or turn it
            // into a transient catalog error. No worker may start another
            // round while the supervisor is joining the group.
            self.ready.store(false, .release);
            self.stopping.store(true, .release);
        }

        pub fn runCatalogCheckpointMaintenance(self: *Self, io: std.Io, root: []const u8, key: [32]u8) void {
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                std.Io.sleep(io, .fromSeconds(2), .awake) catch return;
                if (self.stopping.load(.acquire)) return;
                self.maintainCatalogCheckpoint(root, key) catch |err| {
                    switch (err) {
                        error.Canceled => return,
                        error.CatalogWalSelectionUncertain => {
                            self.wal_recovery_required.store(true, .release);
                            return;
                        },
                        else => {},
                    }
                    if (err != error.ApplicationDecoderUnavailable and (last_error == null or last_error.? != err))
                        std.log.warn("QuePaxa catalog checkpoint maintenance deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    continue;
                };
                last_error = null;
            }
        }

        pub fn reconcileWorkOwnership(self: *Self, now_ns: u64) !?@import("job_state.zig").WorkToken {
            if (!self.ready.load(.acquire)) return null;
            return self.work_coordinator.step(&self.host.voter.catalog, now_ns);
        }

        pub fn runReplicationSources(self: *Self, io: std.Io, root: []const u8, config: @import("../api/http_server.zig").ApiHttpServerConfig, retained: ?@import("../api/source_payload_retention.zig").Store, lake_resolver: ?@import("quepaxa_replication_source_worker.zig").LakeResolver) void {
            const backfill = @import("replication_backfill.zig");
            const foreign = @import("../foreign/mod.zig");
            const table_writes = @import("antfly_source_root").antfly_sources.table_writes;
            const router_api = @import("../api/table_router.zig");
            const group = &self.host.voter.catalog;
            var registry: foreign.Registry = .{};
            defer registry.deinit(self.alloc);
            foreign.registerDefaultPostgresExecutor(self.alloc, &registry) catch |err| {
                std.log.err("QuePaxa replication source provider unavailable err={s}", .{@errorName(err)});
                return;
            };
            const catalog = catalog_http.catalogSource(group);
            var router = router_api.CatalogBackedGroupRouter.init(catalog, 0);
            const credentials = self.service_auth.primary;
            var history_policy_cache: @import("../api/history_policy_provisioning.zig").Cache = .{};
            var delivery: @import("../api/hosted_completion.zig").Hosted = .{
                .catalog = catalog,
                .router = router.router(),
                .executor = self.host.http.executor(),
                .secret = credentials.secret,
                .issuer = credentials.issuer,
                .policy_cache = &history_policy_cache,
            };
            const authorizer = config.destinationAuthorizer();
            var writes = table_writes.HostedProvisionedTableWriteSource.init(root, catalog, router.router(), delivery.executor);
            _ = writes.withSecretStore(config.secret_store);
            _ = writes.withDestinationAuthorization(authorizer);
            _ = writes.withInternalServiceAuth(credentials.secret, credentials.issuer);
            var cursors = [_]backfill.SourceRoundCursor{ .{}, .{} };
            const phases = [_]catalog_http.ReplicationSourceRound{ .snapshot, .streaming };
            var generation: u64 = 0;
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                if (group.localWork()) |owner| {
                    if (owner.generation != generation) {
                        generation = owner.generation;
                        cursors = .{ .{}, .{} };
                        history_policy_cache = .{};
                    }
                    for (phases, &cursors) |phase, *cursor| {
                        if (self.stopping.load(.acquire)) return;
                        const request: RequestContext = .{ .cancellation = .fromAtomic(&self.stopping), .deadline_ns = time.monotonicNs() +| backfill.default_runtime_quantum_ns };
                        if (catalog_http.runReplicationSourceRound(group, owner, &delivery, .{
                            .alloc = self.alloc,
                            .io = io,
                            .registry = &registry,
                            .write_source = writes.source(),
                            .secret_store = config.secret_store,
                            .destination_authorizer = authorizer,
                        }, retained, lake_resolver, phase, cursor, request)) {
                            last_error = null;
                        } else |err| switch (err) {
                            error.Canceled, error.Cancelled => io.checkCancel() catch return,
                            error.NotLeader, error.DeadlineExceeded, error.MetadataSnapshotUnavailable => {},
                            else => if (last_error == null or last_error.? != err) {
                                last_error = err;
                                std.log.warn("QuePaxa replication source round deferred err={s}", .{@errorName(err)});
                            },
                        }
                    }
                }
                io.sleep(.fromSeconds(1), .awake) catch return;
            }
        }

        pub fn runWorkOwnership(self: *Self, io: std.Io) void {
            const restore = self.service_auth.restore;
            defer if (restore) |worker| worker.update(worker.ptr, null) catch {};
            var generation: ?u64 = null;
            var last_error: ?anyerror = null;
            var last_restore_error: ?anyerror = null;
            var last_schema_error: ?anyerror = null;
            var last_resolver_error: ?anyerror = null;
            var next_fk_activation_ns: u64 = 0;
            var last_fk_activation_error: ?anyerror = null;
            var last_validation_error: ?anyerror = null;
            var schema_validation: schema_coordinator.Coordinator = .{};
            var last_expiry_error: ?anyerror = null;
            var last_notification_error: ?anyerror = null;
            var last_temporary_error: ?anyerror = null;
            var last_scope_error: ?anyerror = null;
            var last_source_error: ?anyerror = null;
            var expiry_after: ?@import("changefeed_control.zig").Id = null;
            var notification_cursor: @import("../api/sql/notifications/maintenance.zig").Cursor = .{};
            var temporary_after: u64 = 0;
            var scope_after: u64 = 0;
            var source_after: u96 = 0;
            var next_source_ns: u64 = 0;
            while (!self.stopping.load(.acquire)) {
                const owner = if (self.reconcileWorkOwnership(time.monotonicNs())) |local| owner: {
                    last_error = null;
                    break :owner local;
                } else |err| owner: {
                    if (err == error.Canceled) return;
                    if (last_error == null or last_error.? != err)
                        std.log.warn("QuePaxa metadata work ownership deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    break :owner null;
                };
                if (restore) |worker| {
                    if (worker.update(worker.ptr, owner)) {
                        last_restore_error = null;
                    } else |err| {
                        if (err == error.Canceled) return;
                        if (last_restore_error == null or last_restore_error.? != err)
                            std.log.warn("QuePaxa restore worker deferred err={s}", .{@errorName(err)});
                        last_restore_error = err;
                    }
                }
                if (owner) |token| {
                    if (generation != token.generation) {
                        schema_validation = .{};
                        expiry_after = null;
                        notification_cursor = .{};
                        temporary_after = 0;
                        scope_after = 0;
                        source_after = 0;
                        next_source_ns = 0;
                        std.log.info("QuePaxa metadata work assigned node={d} generation={d}", .{ token.node, token.generation });
                    }
                    generation = token.generation;
                    const now_ns = time.monotonicNs();
                    if (now_ns >= next_source_ns) {
                        next_source_ns = now_ns +| 2 * std.time.ns_per_s;
                        if (catalog_http.reconcilePreparedReplicationSource(&self.host.voter.catalog, token, self.service_auth.primary, &source_after, .{
                            .deadline_ns = now_ns +| std.time.ns_per_s,
                        })) {
                            last_source_error = null;
                        } else |err| switch (err) {
                            error.Canceled, error.Cancelled => return,
                            error.NotLeader, error.DeadlineExceeded, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.MetadataSnapshotUnavailable => {},
                            else => {
                                if (last_source_error == null or last_source_error.? != err)
                                    std.log.warn("QuePaxa replication source activation deferred err={s}", .{@errorName(err)});
                                last_source_error = err;
                            },
                        }
                    }
                    if (now_ns >= next_fk_activation_ns) {
                        next_fk_activation_ns = now_ns +| 5 * std.time.ns_per_s;
                        if (catalog_http.activateSchemaPublicationDecoders(&self.host.voter.catalog, token, .{
                            .deadline_ns = now_ns +| std.time.ns_per_s,
                        })) {
                            last_fk_activation_error = null;
                        } else |err| switch (err) {
                            error.Canceled, error.Cancelled => return,
                            error.NotLeader, error.DeadlineExceeded, error.MetadataMutationNotApplied, error.MetadataSnapshotUnavailable, error.TableTopologyProtocolUpgradeRequired => {},
                            else => {
                                if (last_fk_activation_error == null or last_fk_activation_error.? != err)
                                    std.log.warn("QuePaxa schema decoder activation deferred err={s}", .{@errorName(err)});
                                last_fk_activation_error = err;
                            },
                        }
                    }
                    if (catalog_http.reconcileSchema(&self.host.voter.catalog, token, &schema_validation, time.monotonicNs())) {
                        last_validation_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader => {},
                        else => if (!schema_coordinator.isDeferred(err) and (last_validation_error == null or last_validation_error.? != err)) {
                            std.log.warn("QuePaxa schema validation reconciliation deferred err={s}", .{@errorName(err)});
                            last_validation_error = err;
                        },
                    }
                    // Drain short bootstrap jobs promptly without starving
                    // the other catalog workers on a large upgrade.
                    for (0..8) |_| {
                        if (self.stopping.load(.acquire)) return;
                        const advanced = self.host.voter.catalog.reconcileResolverNamespaces(token) catch |err| switch (err) {
                            error.Canceled, error.Cancelled => return,
                            error.NotLeader, error.PrefixChanged, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => break,
                            else => {
                                if (last_resolver_error == null or last_resolver_error.? != err)
                                    std.log.warn("QuePaxa resolver namespace reconciliation deferred err={s}", .{@errorName(err)});
                                last_resolver_error = err;
                                break;
                            },
                        };
                        last_resolver_error = null;
                        if (!advanced) break;
                    }
                    if (self.host.voter.catalog.finalizeOneSchemaMigration(token)) {
                        last_schema_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader, error.PrefixChanged, error.QuorumUnavailable, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted => {},
                        else => {
                            if (last_schema_error == null or last_schema_error.? != err)
                                std.log.warn("QuePaxa schema migration finalization deferred err={s}", .{@errorName(err)});
                            last_schema_error = err;
                        },
                    }
                    const request: @import("antfly_local_sources").api_operation.RequestContext = .{
                        .cancellation = .fromAtomic(&self.stopping),
                        .deadline_ns = time.monotonicNs() +| std.time.ns_per_s / 4,
                        .principal = .{ .kind = .internal, .subject = "changefeed-maintenance" },
                    };
                    if (catalog_http.expireChangefeeds(&self.host.voter.catalog, token, time.realtimeNs() / std.time.ns_per_s, expiry_after, request)) |next| {
                        expiry_after = next;
                        last_expiry_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader, error.DeadlineExceeded, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown => {},
                        else => {
                            if (last_expiry_error == null or last_expiry_error.? != err)
                                std.log.warn("QuePaxa changefeed expiry deferred err={s}", .{@errorName(err)});
                            last_expiry_error = err;
                        },
                    }
                    const notification_request: @import("antfly_local_sources").api_operation.RequestContext = .{
                        .cancellation = .fromAtomic(&self.stopping),
                        .deadline_ns = time.monotonicNs() +| std.time.ns_per_s / 4,
                        .setting_admin = true,
                    };
                    if (catalog_http.reclaimSqlNotifications(&self.host.voter.catalog, token, &notification_cursor, notification_request)) {
                        last_notification_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader, error.DeadlineExceeded, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.MetadataSnapshotUnavailable => {},
                        else => {
                            if (last_notification_error == null or last_notification_error.? != err)
                                std.log.warn("QuePaxa SQL notification reclamation deferred err={s}", .{@errorName(err)});
                            last_notification_error = err;
                        },
                    }
                    if (catalog_http.retireAbandonedTemporaryNamespace(&self.host.voter.catalog, token, &temporary_after, .{
                        .deadline_ns = time.monotonicNs() +| std.time.ns_per_s / 4,
                    })) {
                        last_temporary_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader, error.DeadlineExceeded, error.MetadataMutationNotApplied, error.MetadataSnapshotUnavailable => {},
                        else => {
                            if (last_temporary_error == null or last_temporary_error.? != err)
                                std.log.warn("QuePaxa temporary namespace retirement deferred err={s}", .{@errorName(err)});
                            last_temporary_error = err;
                        },
                    }
                    if (catalog_http.advanceScopeRetirement(&self.host.voter.catalog, token, scope_after, .{
                        .deadline_ns = time.monotonicNs() +| std.time.ns_per_s,
                        .setting_admin = true,
                        .schema_validation_authority = true,
                    })) |next| {
                        scope_after = next;
                        last_scope_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.NotLeader, error.MetadataSnapshotUnavailable => {},
                        else => {
                            if (!@import("schema_validation/coordinator.zig").isDeferred(err) and
                                (last_scope_error == null or last_scope_error.? != err))
                            {
                                std.log.warn("QuePaxa catalog scope retirement deferred err={s}", .{@errorName(err)});
                                last_scope_error = err;
                            }
                        },
                    }
                } else if (generation) |previous| {
                    std.log.info("QuePaxa metadata work suspended generation={d}", .{previous});
                    generation = null;
                }
                std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
            }
        }

        pub fn runRelationalIndexPublication(self: *Self, io: std.Io) void {
            const catalog = &self.host.voter.catalog;
            var coordinator: @import("relational_index/worker.zig").Coordinator = .{};
            defer coordinator.deinit(io);
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                const owner = catalog.localWork() orelse {
                    // Release volatile plans when ownership leaves this node.
                    if (coordinator.authority != null) {
                        coordinator.deinit(io);
                        coordinator = .{};
                    }
                    io.sleep(.fromSeconds(1), .awake) catch return;
                    continue;
                };
                const advanced = catalog_http.reconcileRelationalIndex(catalog, owner, &coordinator, self.service_auth.primary) catch |err| failed: {
                    if (err == error.Canceled or err == error.Cancelled) {
                        io.checkCancel() catch return;
                        break :failed false;
                    }
                    switch (err) {
                        error.NotLeader,
                        error.DeadlineExceeded,
                        error.MetadataSnapshotUnavailable,
                        error.MetadataMutationNotApplied,
                        error.MetadataMutationOutcomeUnknown,
                        error.TopologyChanged,
                        error.GroupLeaderUnavailable,
                        error.NoAvailableReplica,
                        error.IndexOwnerReceiptChanged,
                        error.GenerationPublicationChanged,
                        error.PrivateIndexRootRecoveryRequired,
                        error.TableTopologyProtocolUpgradeRequired,
                        => {},
                        else => if (last_error == null or last_error.? != err) {
                            std.log.warn("QuePaxa index publication deferred err={s}", .{@errorName(err)});
                            last_error = err;
                        },
                    }
                    break :failed false;
                };
                if (advanced) {
                    last_error = null;
                    continue;
                }
                io.sleep(.fromMilliseconds(250), .awake) catch return;
            }
        }

        const PublicationWorker = @import("../api/logical_replication_capture_worker.zig");
        const TableRouter = @import("../api/table_router.zig");
        const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;

        fn publicationOwnerCall(self: *Self, a: std.mem.Allocator, group: u64, table: []const u8, comptime operation: PublicationWorker.OwnerOperation, request: anytype, context: RequestContext) !operation.Result() {
            try context.ensureActive();
            const owner: PublicationWorker.RemoteOwner = .{
                .executor = self.host.http.executor(),
                .secret = self.service_auth.primary.secret,
                .issuer = self.service_auth.primary.issuer,
            };
            const catalog = &self.host.voter.catalog;
            const admin = catalog_http.adminSource(catalog);
            var snapshot = try admin.vtable.linearizable_snapshot.?(admin.ptr, context);
            defer admin.vtable.free_admin_snapshot(admin.ptr, &snapshot);
            for (snapshot.ranges) |range| {
                if (range.group_id != group) continue;
                if (try owner.shardOwner(a, &snapshot, range.table_id, group, context)) |uri| {
                    defer a.free(uri);
                    return owner.call(a, uri, group, table, operation, request, context);
                }
                break;
            } else return error.TopologyChanged;

            const source = catalog_http.catalogSource(catalog);
            var router = TableRouter.CatalogBackedGroupRouter.init(source, 0);
            const routes_at_deadline = router.router().withBudget(.{ .clock = .{
                .deadline_ns = context.deadline_ns,
                .cancellation = context.cancellation,
            } });
            var route = (try TableRouter.resolveGroupRoute(a, source, routes_at_deadline, group, .prefer_leader)) orelse return error.GroupLeaderUnavailable;
            defer route.deinit(a);
            const remote = switch (route) {
                .remote => |remote| remote,
                .local => return error.GroupLeaderUnavailable,
            };
            return owner.call(a, remote.base_uri, group, table, operation, request, context);
        }

        fn observePublicationOwner(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, request: PublicationWorker.Capture.Request, context: RequestContext) !PublicationWorker.Receipt {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.publicationOwnerCall(a, try PublicationWorker.ownerGroup(request), table, .capture, request, context);
        }

        fn collectPublicationOutbox(ptr: *anyopaque, a: std.mem.Allocator, table: []const u8, request: PublicationWorker.Publisher.GcPermission, context: RequestContext) !PublicationWorker.Proofs.CollectionReceipt {
            const self: *Self = @ptrCast(@alignCast(ptr));
            return self.publicationOwnerCall(a, request.debt.reference.group_id, table, .collection, request, context);
        }

        pub fn runLogicalPublication(self: *Self, io: std.Io) void {
            const catalog = &self.host.voter.catalog;
            const driver: PublicationWorker.Driver = .{ .ptr = self, .execute = observePublicationOwner, .collect = collectPublicationOutbox };
            var generation: u64 = 0;
            var after: ?@import("../system_catalog/replication/installation.zig").Address = null;
            var collection_after: ?PublicationWorker.CollectionCursor = null;
            var collection_turn = false;
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                io.sleep(.fromMilliseconds(500), .awake) catch return;
                if (self.stopping.load(.acquire)) return;
                const owner = catalog.localWork() orelse continue;
                if (owner.generation != generation) {
                    generation = owner.generation;
                    after = null;
                    collection_after = null;
                }
                const source = catalog_http.publicationWorkerSource(catalog, owner);
                const context: RequestContext = .{ .setting_admin = true, .cancellation = .fromAtomic(&self.stopping), .deadline_ns = time.monotonicNs() +| 5 * std.time.ns_per_s };
                collection_turn = !collection_turn;
                if (collection_turn) {
                    const collected = PublicationWorker.stepCollection(self.alloc, source, driver, &collection_after, context) catch |err| switch (err) {
                        error.TableTopologyProtocolUpgradeRequired => false,
                        else => {
                            if (err == error.Canceled or err == error.Cancelled) io.checkCancel() catch return;
                            if (err != error.NotLeader and (last_error == null or last_error.? != @as(anyerror, err)))
                                std.log.warn("QuePaxa logical publication collection deferred err={s}", .{@errorName(err)});
                            last_error = err;
                            continue;
                        },
                    };
                    if (collected) {
                        last_error = null;
                        continue;
                    }
                }
                PublicationWorker.step(self.alloc, source, driver, &after, context) catch |err| {
                    if (err == error.Canceled or err == error.Cancelled) io.checkCancel() catch return;
                    if (err != error.NotLeader and (last_error == null or last_error.? != @as(anyerror, err)))
                        std.log.warn("QuePaxa logical publication deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    continue;
                };
                last_error = null;
            }
        }

        pub fn runChangefeedPressure(self: *Self, io: std.Io) void {
            const catalog = &self.host.voter.catalog;
            var after: ?@import("changefeed_control.zig").Id = null;
            var generation: u64 = 0;
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                if (catalog.acquireWork()) |owner| {
                    if (generation != owner.generation) {
                        after = null;
                        generation = owner.generation;
                    }
                    const request: @import("antfly_local_sources").api_operation.RequestContext = .{
                        .cancellation = .fromAtomic(&self.stopping),
                        .deadline_ns = time.monotonicNs() +| 5 * std.time.ns_per_s,
                        .principal = .{ .kind = .internal, .subject = "changefeed-maintenance" },
                    };
                    if (catalog_http.probeChangefeedPressure(catalog, owner, self.service_auth.primary, time.realtimeNs() / std.time.ns_per_s, after, request)) |next| {
                        after = next;
                        last_error = null;
                    } else |err| switch (err) {
                        error.Canceled, error.Cancelled => return,
                        error.DeadlineExceeded, error.MetadataMutationOutcomeUnknown, error.MetadataSnapshotUnavailable, error.NotLeader => {},
                        else => {
                            if (last_error == null or last_error.? != err)
                                std.log.warn("QuePaxa changefeed pressure probe deferred err={s}", .{@errorName(err)});
                            last_error = err;
                        },
                    }
                } else |err| switch (err) {
                    error.Canceled, error.Cancelled => return,
                    else => {},
                }
                std.Io.sleep(io, .fromSeconds(if (after == null) 5 else 1), .awake) catch return;
            }
        }

        pub fn runSplitReconciliation(self: *Self, io: std.Io, allocation: @import("reconciler.zig").Reconciler.Config) void {
            const splitting = @import("quepaxa_split_reconciliation.zig");
            const catalog = &self.host.voter.catalog;
            var config = allocation;
            config.automatic_transition_backend = .quepaxa;
            config.allow_automatic_merges = catalog.allow_online_merge_admissions;
            var planner = @import("reconciler.zig").Reconciler.initWithConfig(self.alloc, config);
            defer planner.deinit();
            var cursor: splitting.Reconciler = .{};
            var last_admission_error: ?anyerror = null;
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                {
                    var arena = std.heap.ArenaAllocator.init(self.alloc);
                    defer arena.deinit();
                    var client = @import("../api/http_client.zig").ApiHttpClient.init(arena.allocator(), catalog.peer.transport);
                    _ = client.withInternalServiceAuth(self.service_auth.primary.secret, self.service_auth.primary.issuer);
                    if (catalog.acquireWork()) |work| {
                        if (splitting.admitAutomatic(catalog, work, &client, &planner)) {
                            last_admission_error = null;
                        } else |err| {
                            if (err == error.Canceled or err == error.Cancelled) return;
                            if (err != error.NotLeader and err != error.PrefixChanged and (last_admission_error == null or last_admission_error.? != err))
                                std.log.warn("QuePaxa automatic shard transition admission deferred err={s}", .{@errorName(err)});
                            last_admission_error = err;
                        }
                        if (cursor.step(catalog, work, &client)) {
                            last_error = null;
                        } else |err| {
                            if (err == error.Canceled or err == error.Cancelled) return;
                            if (err != error.NotLeader and err != error.PrefixChanged and (last_error == null or last_error.? != err))
                                std.log.warn("QuePaxa split cutover deferred err={s}", .{@errorName(err)});
                            last_error = err;
                        }
                    } else |err| {
                        if (err == error.Canceled) return;
                    }
                }
                std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
            }
        }

        pub fn runStatementReconciliation(self: *Self, io: std.Io) void {
            const Service = @import("service.zig").MetadataHttpService;
            const group = &self.host.voter.catalog;
            const Owner = StatementOwner(@TypeOf(group.*));
            var cursor: Service.ActivationCursor = .{};
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                Owner.step(group, self.service_auth.primary, &cursor, .fromAtomic(&self.stopping)) catch |err| {
                    if (err == error.Canceled or err == error.Cancelled or self.stopping.load(.acquire)) return;
                    if (err != error.NotLeader and err != error.PrefixChanged and (last_error == null or last_error.? != err))
                        std.log.warn("QuePaxa statement activation deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
                    continue;
                };
                last_error = null;
                if (self.stopping.load(.acquire)) return;
                std.Io.sleep(io, .fromNanoseconds(cursor.takeRetryDelayNs()), .awake) catch return;
            }
        }

        pub fn runOnlineMergeReconciliation(self: *Self, io: std.Io) void {
            const catalog = &self.host.voter.catalog;
            var reconciliation: @import("quepaxa_online_merge.zig").Reconciler = .{};
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                const worked = self.stepOnlineMerge(catalog, &reconciliation) catch |err| retry: {
                    if (err == error.Canceled or err == error.Cancelled) return;
                    if (err != error.NotLeader and err != error.PrefixChanged and (last_error == null or last_error.? != err))
                        std.log.warn("QuePaxa merge reconciliation deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    break :retry false;
                };
                if (worked) last_error = null;
                std.Io.sleep(io, .fromMilliseconds(if (worked) 100 else 1000), .awake) catch return;
            }
        }

        fn stepOnlineMerge(self: *Self, catalog: anytype, reconciliation: *@import("quepaxa_online_merge.zig").Reconciler) !bool {
            const work = try catalog.acquireWork();
            return reconciliation.step(catalog, work, self.service_auth.primary, catalog.allow_online_merge_admissions);
        }

        pub fn runSuccessorReconciliation(self: *Self, io: std.Io, allocation: @import("reconciler.zig").Reconciler.Config) void {
            const catalog = &self.host.voter.catalog;
            const client: successor_reconciliation.Client = .{
                .io = io,
                .executor = catalog.peer.transport,
                .service = self.service_auth.primary,
                .setting_secret = self.service_auth.setting_authority_secret.?,
                .setting_issuer = self.service_auth.setting_authority_issuer.?,
            };
            var config = allocation;
            config.automatic_transition_backend = .quepaxa;
            config.allow_automatic_merges = catalog.allow_online_merge_admissions;
            var planner = @import("reconciler.zig").Reconciler.initWithConfig(self.alloc, config);
            defer planner.deinit();
            var cursor: successor_reconciliation.Reconciler = .{
                .range_planner = if (self.host.profile.initial_placement_backend == .quepaxa and config.hasRangeWork()) &planner else null,
            };
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                const worked = self.reconcileSuccessorStep(&cursor, client) catch |err| retry: {
                    if (err == error.Canceled) return;
                    if (err != error.NotLeader and (last_error == null or last_error.? != err))
                        std.log.warn("QuePaxa voter replacement deferred err={s}", .{@errorName(err)});
                    last_error = err;
                    break :retry false;
                };
                if (worked) last_error = null;
                std.Io.sleep(io, .fromMilliseconds(if (worked) 100 else 1000), .awake) catch return;
            }
        }

        fn recoveryCut(self: *Self, ctx: *httpx.Context) !httpx.Response {
            if (!self.ready.load(.acquire)) return ctx.status(503).text("catalog activation pending");
            const body = (try ctx.body()) orelse return ctx.status(400).text("missing request");
            if (body.len > 512) return ctx.status(413).text("request too large");
            const Request = struct {
                node: u64,
                incarnation: []const u8,
                generation: []const u8,
                index: ?u64 = null,
            };
            const parsed = std.json.parseFromSlice(Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid recovery request");
            defer parsed.deinit();
            const input = parsed.value;
            if (input.index == 0) return ctx.status(400).text("invalid recovery index");
            const profile = self.host.profile;
            const generation: []const u8 = if (profile.voter_generation) |*v| v else "";
            const catalog = &self.host.voter.catalog;
            const cfg = catalog.peer.log.config;
            if (input.node != cfg.node or !std.mem.eql(u8, input.incarnation, &profile.incarnation) or !std.mem.eql(u8, input.generation, generation))
                return ctx.status(409).text("wrong catalog voter or generation");
            const cut = catalog.recoveryCut(input.index) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled => return err,
                error.SnapshotRequired => return ctx.status(409).text("catalog cut compacted"),
                else => return ctx.status(503).text("catalog cut unavailable"),
            };
            const prefix = std.fmt.bytesToHex(cut.prefix, .lower);
            return ctx.json(.{
                .version = 1,
                .group = cut.group,
                .node = cfg.node,
                .members = cfg.members,
                .epoch = cfg.epoch,
                .incarnation = @as([]const u8, &cut.incarnation),
                .generation = generation,
                .index = cut.index,
                .prefix = @as([]const u8, &prefix),
            });
        }

        fn journalCounters(self: *Self, ctx: *httpx.Context) !httpx.Response {
            if (!self.ready.load(.acquire)) return ctx.status(503).text("catalog activation pending");
            const catalog = &self.host.voter.catalog;
            return ctx.json(.{
                .version = 1,
                .node = catalog.peer.log.config.node,
                .system_catalog = catalog.system_catalog_proposals.snapshot(),
                .sequence_counter = catalog.sequence_counter_proposals.snapshot(),
                .other = catalog.other_journaled_proposals.snapshot(),
            });
        }

        fn reconcileSuccessorStep(self: *Self, cursor: *successor_reconciliation.Reconciler, client: successor_reconciliation.Client) !bool {
            const catalog = &self.host.voter.catalog;
            return cursor.reconcile(catalog, client, self.host.profile.repair_placements, self.host.profile.repair_failed_stores);
        }

        pub fn deinit(self: *Self, deadline: lifecycle.ShutdownDeadline) void {
            self.ready.store(false, .release);
            self.admin_listener.shutdown(deadline.remainingMilliseconds());
            self.admin_listener.join() catch |err| std.log.err("QuePaxa catalog admin listener shutdown err={s}", .{@errorName(err)});
            self.http_server.deinit();
            self.admin.deinit();
            self.peer_listener.deinitWithTimeout(deadline.remainingMilliseconds()) catch |err| std.log.err("QuePaxa catalog peer listener shutdown err={s}", .{@errorName(err)});
            self.host.voter.catalog.ranked_sql = null;
            if (self.ranked_gate) |gate| self.alloc.destroy(gate);
            self.alloc.destroy(self);
        }

        fn rankedControl(self: *Self, ctx: *httpx.Context) !httpx.Response {
            if (!self.ready.load(.acquire)) return ctx.status(503).text("catalog activation pending");
            const body = (try ctx.body()) orelse return ctx.status(400).text("missing request");
            if (body.len > 512) return ctx.status(413).text("request too large");
            const Control = struct {
                incarnation: []const u8,
                generation: []const u8,
                action: ranked.Action,
                expected_epoch: ?u64 = null,
            };
            const parsed = std.json.parseFromSlice(Control, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid control");
            defer parsed.deinit();
            const input = parsed.value;
            const profile = self.host.profile;
            const generation: []const u8 = if (profile.voter_generation) |*v| v else "";
            if (!std.mem.eql(u8, input.incarnation, &profile.incarnation) or !std.mem.eql(u8, input.generation, generation))
                return ctx.status(409).text("wrong catalog generation");
            if ((input.action == .status) != (input.expected_epoch == null)) return ctx.status(400).text("invalid control epoch");
            const catalog = &self.host.voter.catalog;
            const state = catalog.rankedControl(input.action, input.expected_epoch) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled => return err,
                else => return ctx.status(503).text(@errorName(err)),
            };
            return ctx.json(.{ .version = 1, .node = catalog.peer.log.config.node, .incarnation = @as([]const u8, &profile.incarnation), .generation = generation, .active = state.active, .epoch = state.epoch });
        }

        fn health(_: *Self, ctx: *httpx.Context) !httpx.Response {
            return ctx.text("ok");
        }

        fn readiness(self: *Self, ctx: *httpx.Context) !httpx.Response {
            if (!self.ready.load(.acquire)) return ctx.status(503).text("catalog activation pending");
            return ctx.text("ok");
        }
    };
}

// A single attempt borrows one exact work token. A new owner must
// rediscover any pending preparation from the replicated projection.
fn StatementOwner(comptime Group: type) type {
    return struct {
        const Owner = @This();
        const Service = @import("service.zig").MetadataHttpService;
        const Catalog = @import("quepaxa_catalog.zig");
        const Activation = @import("storage/statement_activation.zig");
        const Request = @import("antfly_local_sources").api_operation.RequestContext;
        const storage = @import("storage/mod.zig");

        group: *Group,
        token: @import("job_state.zig").WorkToken,
        metadata_group_id: u64,
        alloc: std.mem.Allocator,
        internal_service_secret: []const u8,
        internal_service_issuer: []const u8,

        fn step(group: *Group, credentials: auth.Config, cursor: *Service.ActivationCursor, cancellation: @import("antfly_local_sources").api_operation.CancellationToken) !void {
            var owner = Owner{
                .group = group,
                .token = try group.acquireWork(),
                .metadata_group_id = group.peer.log.config.group,
                .alloc = group.peer.alloc,
                .internal_service_secret = credentials.secret,
                .internal_service_issuer = credentials.issuer,
            };
            try Service.resumeStatementFor(&owner, cursor, .{ .ptr = &owner, .deliver = deliver }, cancellation);
        }

        fn deliver(ptr: *anyopaque, intent: Activation.Intent, digest: [32]u8, range: Activation.Range, request: Request) anyerror!Activation.Ack {
            const owner: *Owner = @ptrCast(@alignCast(ptr));
            return Service.deliverStatementFor(owner, intent, digest, range, request);
        }

        pub fn projectedStore(self: *Owner) ?*storage.ApplyStore {
            return self.group.store;
        }

        pub fn statementExecutor(self: *Owner) @import("../raft/transport/http_common.zig").RequestExecutor {
            return self.group.peer.transport;
        }

        pub fn statementIo(self: *Owner) std.Io {
            return self.group.peer.io;
        }

        pub fn statementLeaderTerm(self: *Owner, request: Request) !u64 {
            try request.ensureActive();
            if (!self.group.locallyHoldsWork(self.token.generation)) return error.NotLeader;
            return self.token.generation;
        }

        pub fn ensureLinearizableReadWithContext(self: *Owner, request: Request) !void {
            _ = try catalog_http.runCatalogRequest(Catalog.ReadCut, self.group, request, Group.readWorkCut, .{ self.group, self.token });
        }

        pub fn submitStatement(self: *Owner, generation: u64, command: storage.TransitionCommand, request: Request) !void {
            if (generation != self.token.generation) return error.NotLeader;
            try catalog_http.runCatalogRequest(void, self.group, request, publish, .{ self, command });
        }

        fn publish(self: *Owner, command: storage.TransitionCommand) !void {
            try self.group.ensureStatementReady(self.token, command);
            const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
            const receipt = try self.group.publishWork(self.token, entropy.interface().int(u128) | 1, command);
            _ = try self.group.waitForApplied(receipt);
        }
    };
}
