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
const record_reader = @import("antfly-json").records;
const maintenance = @import("catalog_maintenance.zig");
const httpx = @import("httpx");
const admission = @import("catalog_admission.zig");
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
const publication_scheduler = @import("catalog_publication.zig");
const WorkToken = @import("job_state.zig").WorkToken;
const replica_root = @import("../replication/replica_root.zig");

/// Offline catalog operations release the replica lock to reopen a voter.
/// The sibling name must keep referring to this lock throughout publication.
pub const MetadataRootLock = struct {
    allocator: std.mem.Allocator,
    path: []const u8,
    file: std.Io.File,

    pub fn close(self: MetadataRootLock, io: std.Io) void {
        self.file.close(io);
        self.allocator.free(self.path);
    }

    pub fn requireCurrent(self: MetadataRootLock, io: std.Io) !void {
        const named = std.Io.Dir.cwd().statFile(io, self.path, .{ .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return error.SourceFileChanged,
            else => return err,
        };
        if (named.kind != .file or named.inode != (try self.file.stat(io)).inode) return error.SourceFileChanged;
    }
};

/// Both metadata process modes hold the same lock for the configured root.
/// Keep the lock beside the root so an empty QuePaxa directory can enroll.
pub fn lockMetadataRoot(a: std.mem.Allocator, io: std.Io, root: []const u8, engine: enum { raft, quepaxa }) !MetadataRootLock {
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
    const path = try std.fs.path.join(a, &.{ parent_path, lock_name });
    errdefer a.free(path);
    const held: MetadataRootLock = .{ .file = lock, .allocator = a, .path = path };
    try held.requireCurrent(io);
    if (engine == .raft) {
        const replica_dir = parent.openDir(io, name, .{ .iterate = true, .follow_symlinks = false }) catch |err| switch (err) {
            error.FileNotFound => return held,
            else => return err,
        };
        defer replica_dir.close(io);
        if (try replica_root.hasEnrollment(io, replica_dir)) return error.QuePaxaCatalogRoot;
    }
    return held;
}

/// The production mount installs all application callbacks together.
pub const HostedPort = struct {
    recovery: @import("../api/catalog_recovery.zig").Driver,
    catalog_features: u32,
    secret_store: ?*@import("antfly_local_sources").common_secrets.FileStore,
    ptr: *anyopaque,
    register: *const fn (*anyopaque, *httpx.Server) anyerror!void,
    update: *const fn (*anyopaque, ?WorkToken, *const std.atomic.Value(bool)) void,
    restore_progress: *@import("restore_dispatch.zig").Progress,
    available: *const fn (*anyopaque) bool,
    require_current: *const fn (*anyopaque) anyerror!void,
};

pub const Mount = union(enum) {
    control_only,
    hosted: HostedPort,
};

pub const ServiceAuth = admission.ServiceAuth;

pub fn Server(comptime voters: usize) type {
    return struct {
        pub const Host = hosted.Host(voters);
        const Self = @This();
        pub const Address = struct { host: []const u8, port: u16 };

        alloc: std.mem.Allocator,
        host: *Host,
        admin: *routes.MetadataHttpServer,
        routing_watch: @import("catalog_watch.zig").RoutingWatch = undefined,
        registration: @import("node_operations.zig").RegistrationBackend,
        http_server: httpx.Server,
        admin_listener: httpx.ListenerTask,
        peer_listener: PeerListener,
        service_auth: ServiceAuth,
        application: ?HostedPort,
        ranked_gate: ?*ranked.Gate = null,
        ready: std.atomic.Value(bool) = .init(false),
        stopping: std.atomic.Value(bool) = .init(false),
        wal_recovery_required: std.atomic.Value(bool) = .init(false),
        maintenance_failure: std.atomic.Value(u16) = .init(0),
        work_coordinator: @import("quepaxa_catalog.zig").WorkCoordinator = .{},

        pub fn hasPublicCatalog(self: *Self) bool {
            return self.application != null;
        }

        pub fn readError(_: *Self, err: anyerror) anyerror {
            return catalog_http.readAvailabilityError(err);
        }

        pub fn admitWorker(self: *Self, worker: admission.Worker) !admission.Handling {
            const mounted = self.application orelse return .unavailable;
            if (!mounted.available(mounted.ptr)) return .unavailable;
            // A scheduler bit can outlive the quorum that granted it. Reject
            // a stale hint before polling a job or staging private scan keys.
            // The handler checks the publication fence again at submission.
            if (worker == .restore or worker == .privacy) try mounted.require_current(mounted.ptr);
            return .local;
        }

        pub fn start(a: std.mem.Allocator, io: std.Io, host: *Host, peer: Address, admin: Address, credentials: ServiceAuth, mount: Mount) !*Self {
            const application: ?HostedPort = switch (mount) {
                .control_only => null,
                .hosted => |port| port,
            };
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
            host.voter.catalog.replica_transport = .{
                .executor = host.voter.catalog.peer.transport,
                .secret = credentials.primary.secret,
                .issuer = credentials.primary.issuer,
            };
            errdefer host.voter.catalog.replica_transport = null;
            const features = @import("catalog_capabilities.zig");
            self.* = .{
                .ranked_gate = gate,
                .alloc = a,
                .host = host,
                .admin = try routes.MetadataHttpServer.createHosted(a, .{
                    .internal_service_auth_capability = auth.capability(.enforce, credentials.verification_secret != null),
                    .secret_store = if (application) |app| app.secret_store else null,
                    .setting_authority_secret = credentials.setting_authority_secret,
                    .setting_authority_issuer = credentials.setting_authority_issuer,
                }, catalog_http.adminSource(&host.voter.catalog), .{
                    .catalog_features = if (application) |app| app.catalog_features else features.forPeerMaintenance(features.hosted(false), false),
                    .worker_hint = if (application) |app| .{ .ptr = app.ptr, .available = app.available } else null,
                    .pg_publications = catalog_http.pgPublicationPort(&host.voter.catalog),
                    .changefeed_scan = catalog_http.changefeedScan(&host.voter.catalog),
                }),
                .registration = catalog_http.nodeRegistrationBackend(&host.voter.catalog),
                .http_server = httpx.Server.initWithConfig(a, io, .{
                    .host = admin.host,
                    .port = admin.port,
                    .handler_thread_stack_size = routes.catalog_handler_stack_size,
                }),
                .admin_listener = undefined,
                .peer_listener = undefined,
                .service_auth = credentials,
                .application = application,
            };
            errdefer self.admin.destroyHosted();
            errdefer self.http_server.deinit();
            const catalog = &host.voter.catalog;
            try self.routing_watch.attach(catalog.peer.log.config.group, catalog.store);
            errdefer self.routing_watch.detach(catalog.store);
            catalog.routing_watch = &self.routing_watch;
            errdefer catalog.routing_watch = null;
            try self.http_server.use(admission.middleware(self, .listener));
            try self.http_server.post("/internal/v1/catalog/recovery-cut", httpx.Handler.bind(self, recoveryCut));
            try self.http_server.get("/internal/v1/catalog/journal-counters", httpx.Handler.bind(self, journalCounters));
            if (gate != null) try self.http_server.post("/internal/v1/catalog/ranked-sql", httpx.Handler.bind(self, rankedControl));
            try self.http_server.get("/healthz", httpx.Handler.bind(self, health));
            try self.http_server.get("/readyz", httpx.Handler.bind(self, readiness));
            try routes.MetadataHttpServer.registerNodeRegistrationBackend(&self.http_server, &self.registration);
            try self.admin.registerCatalogRoutes(&self.http_server);
            if (application) |app| try app.register(app.ptr, &self.http_server);
            self.peer_listener = try PeerListener.startBounded(a, io, host.router.executor(), peer.host, peer.port, host.voter.catalog.peer.config.max_frame_bytes, routes.catalog_handler_stack_size);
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
            const failure = self.maintenance_failure.load(.acquire);
            if (failure != 0) return @errorFromInt(failure);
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
            if (try self.host.recoverLiveCatalog(root, key, .fromAtomic(&self.stopping))) return;
            if (self.host.profile.compact_after_entries) |threshold|
                _ = try self.host.compactLiveCatalog(root, key, threshold);
        }

        pub fn stopWorkers(self: *Self) void {
            // An inner RPC can consume the group's cancellation or turn it
            // into a transient catalog error. No worker may start another
            // round while the supervisor is joining the group.
            self.ready.store(false, .release);
            self.stopping.store(true, .release);
            if (self.application) |app| app.restore_progress.interrupt(self.host.voter.catalog.peer.io);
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

        pub fn runReplicationSources(self: *Self, io: std.Io, root: []const u8, config: @import("antfly_source_root").antfly_sources.http_server.ApiHttpServerConfig, retained: ?@import("../api/source_payload_retention.zig").Store, lake_resolver: ?@import("quepaxa_replication_source_worker.zig").LakeResolver) void {
            const backfill = @import("replication_backfill.zig");
            const source_schedule = @import("replication_source_schedule.zig");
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
            const runner: backfill.SnapshotBackfillRunner = .{
                .alloc = self.alloc,
                .io = io,
                .registry = &registry,
                .write_source = writes.source(),
                .secret_store = config.secret_store,
                .destination_authorizer = authorizer,
            };
            var schedule: source_schedule.Schedule = .{};
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                if (group.localWork()) |owner| {
                    if (!schedule.matches(owner)) history_policy_cache = .{};
                    if (schedule.run(owner, &self.stopping, catalog_http.runReplicationSourceRound, .{ group, &delivery, runner, retained, lake_resolver })) {
                        last_error = null;
                    } else |err| switch (source_schedule.disposition(err)) {
                        .canceled => {
                            if (self.stopping.load(.acquire)) return;
                            io.checkCancel() catch return;
                        },
                        .suspended => {},
                        .deferred, .failed => |state| if (last_error == null or last_error.? != err) {
                            last_error = err;
                            state.report(err);
                        },
                    }
                }
                io.sleep(.fromMilliseconds(source_schedule.interval_ms), .awake) catch return;
            }
        }

        pub fn runWorkOwnership(self: *Self, io: std.Io) void {
            defer if (self.application) |worker| worker.update(worker.ptr, null, &self.stopping);
            var assignment: ?WorkToken = null;
            var last_error: ?anyerror = null;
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

                if (owner) |token| {
                    if (assignment == null or !std.meta.eql(assignment.?, token)) {
                        std.log.info("QuePaxa metadata work assigned node={d} generation={d}", .{ token.node, token.generation });
                    }
                    assignment = token;
                } else if (assignment) |previous| {
                    std.log.info("QuePaxa metadata work suspended generation={d}", .{previous.generation});
                    assignment = null;
                }
                if (self.application) |worker| {
                    if (owner) |held| {
                        const refresh_at = time.monotonicNs() +| std.time.ns_per_s;
                        worker.restore_progress.pollAssigned(io, &self.stopping, held, refresh_at, &self.host.voter.catalog, worker);
                        continue;
                    }
                    worker.update(worker.ptr, null, &self.stopping);
                }
                std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
            }
        }

        pub fn runCatalogMaintenance(self: *Self, io: std.Io, jobs: @import("antfly_local_sources").storage_background_runtime.DurableJobLane, owner_id: u64) void {
            var host = catalog_http.maintenanceHost(&self.host.voter.catalog, &self.stopping);
            if (self.application) |app| host.recovery = app.recovery;
            host.failure = &self.maintenance_failure;
            var control: maintenance.Control = .{};
            var background: maintenance.Background(@TypeOf(host)) = .{};
            defer jobs.closeOwner(owner_id);
            while (!self.stopping.load(.acquire)) {
                // All replicas prepare apply proofs. Expiry must continue
                // without an assignment and while the work queues are full.
                const now = time.monotonicNs();
                self.host.voter.catalog.store.expireRelationPublicationProofs(now) catch |err| {
                    if (!maintenance.deferStorageFailure(err) and err != error.ResourceTemporarilyUnavailable and err != error.Canceled)
                        _ = self.maintenance_failure.cmpxchgStrong(0, @intFromError(err), .acq_rel, .acquire);
                };
                background.tick(host, jobs, owner_id, now);
                control.tick(host);
                io.sleep(.fromMilliseconds(500), .awake) catch return;
            }
        }

        pub fn runCatalogPublication(self: *Self, io: std.Io, manager: ?*@import("antfly_local_sources").storage_resource_manager.ResourceManager) void {
            var scheduler: publication_scheduler.Scheduler = .{};
            defer scheduler.deinit(io);
            const Driver = struct {
                server: *Self,
                manager: @TypeOf(manager),

                fn advance(driver: @This(), work: *publication_scheduler.Scheduler, _: std.Io) !bool {
                    const server = driver.server;
                    const catalog = &server.host.voter.catalog;
                    const owner = catalog.localWork() orelse return work.suspendAssignment(catalog.peer.io);
                    return catalog_http.reconcilePublication(catalog, owner, work, server.service_auth.primary, driver.manager, .fromAtomic(&server.stopping));
                }
            };
            scheduler.run(io, &self.stopping, Driver{ .server = self, .manager = manager }, Driver.advance);
        }

        pub fn runSplitReconciliation(self: *Self, io: std.Io, allocation: @import("reconciler.zig").Reconciler.Config) void {
            const splitting = @import("quepaxa_split_reconciliation.zig");
            const catalog = &self.host.voter.catalog;
            var config = allocation;
            config.automatic_transition_backend = .quepaxa;
            var planner = @import("reconciler.zig").Reconciler.initWithConfig(self.alloc, config);
            defer planner.deinit();
            var cursor: splitting.Reconciler = .{};
            var parents: u64 = 0;
            var decided: u64 = 0;
            var last_decision_error: ?anyerror = null;
            var last_parent_error: ?anyerror = null;
            var last_admission_error: ?anyerror = null;
            var last_error: ?anyerror = null;
            while (!self.stopping.load(.acquire)) {
                {
                    var arena = std.heap.ArenaAllocator.init(self.alloc);
                    defer arena.deinit();
                    var client = @import("../api/http_client.zig").ApiHttpClient.init(arena.allocator(), catalog.peer.transport);
                    _ = client.withInternalServiceAuth(self.service_auth.primary.secret, self.service_auth.primary.issuer);
                    if (catalog.acquireWork()) |work| {
                        if (catalog.initial_placement_backend == .quepaxa) {
                            if (splitting.admitAutomatic(catalog, work, &client, &planner)) {
                                last_admission_error = null;
                            } else |err| {
                                if (err == error.Canceled or err == error.Cancelled) return;
                                if (err != error.NotLeader and err != error.PrefixChanged and (last_admission_error == null or last_admission_error.? != err))
                                    std.log.warn("QuePaxa automatic shard transition admission deferred err={s}", .{@errorName(err)});
                                last_admission_error = err;
                            }
                        }
                        const Owner = StatementOwner(@TypeOf(catalog.*));
                        const Service = @import("service.zig").MetadataHttpService;
                        var owner = Owner.forWork(catalog, work, self.service_auth.primary);
                        const cancellation: @import("antfly_local_sources").api_operation.CancellationToken = .fromAtomic(&self.stopping);
                        // Decided publications must progress independently
                        // of other ranges still waiting for their copy.
                        if (Service.resumeStatementSplit(&owner, &decided, null, cancellation)) {
                            last_decision_error = null;
                        } else |err| {
                            if (err == error.Canceled or err == error.Cancelled) return;
                            if (err != error.NotLeader and err != error.PrefixChanged and (last_decision_error == null or last_decision_error.? != err))
                                std.log.warn("QuePaxa statement split publication deferred err={s}", .{@errorName(err)});
                            last_decision_error = err;
                        }
                        // The source controller sees only splits. Parent work
                        // must advance across both split and merge IDs.
                        if (Service.resumeStatementParents(&owner, &parents, null, .{ .ptr = &owner, .deliver = Owner.deliver }, cancellation)) {
                            last_parent_error = null;
                        } else |err| {
                            if (err == error.Canceled or err == error.Cancelled) return;
                            if (err != error.NotLeader and err != error.PrefixChanged and err != error.SplitBootstrapIncomplete and (last_parent_error == null or last_parent_error.? != err))
                                std.log.warn("QuePaxa statement split parent work deferred err={s}", .{@errorName(err)});
                            last_parent_error = err;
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
            defer reconciliation.deinit(catalog.peer.alloc);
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
            var planner = @import("reconciler.zig").Reconciler.initWithConfig(self.alloc, config);
            defer planner.deinit();
            var cursor: successor_reconciliation.Reconciler = .{
                .range_planner = if (catalog.initial_placement_backend == .quepaxa and config.hasRangeWork()) &planner else null,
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
            const parsed = record_reader.parseFromSlice(Request, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid recovery request");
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
            self.admin.destroyHosted();
            self.peer_listener.deinitWithTimeout(deadline.remainingMilliseconds()) catch |err| std.log.err("QuePaxa catalog peer listener shutdown err={s}", .{@errorName(err)});
            self.host.voter.catalog.routing_watch = null;
            self.routing_watch.detach(self.host.voter.catalog.store);
            self.host.voter.catalog.replica_transport = null;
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
            const parsed = record_reader.parseFromSlice(Control, ctx.allocator, body, .{}) catch return ctx.status(400).text("invalid control");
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
pub fn StatementOwner(comptime Group: type) type {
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

        // Inbound grant requests never campaign for work or carry
        // outbound credentials. Every grant revalidates this generation.
        pub fn reader(group: *Group) !Owner {
            return .{
                .group = group,
                .token = group.localWork() orelse return error.NotLeader,
                .metadata_group_id = group.peer.log.config.group,
                .alloc = group.peer.alloc,
                .internal_service_secret = "",
                .internal_service_issuer = "",
            };
        }

        fn forWork(group: *Group, token: @import("job_state.zig").WorkToken, credentials: auth.Config) Owner {
            return .{
                .group = group,
                .token = token,
                .metadata_group_id = group.peer.log.config.group,
                .alloc = group.peer.alloc,
                .internal_service_secret = credentials.secret,
                .internal_service_issuer = credentials.issuer,
            };
        }

        pub fn prepareOnlineMergeSourceCheckpoints(self: *Owner, a: std.mem.Allocator, row: @import("transition_state.zig").MergeTransitionRecord, request: Request) !bool {
            return @import("quepaxa_catalog_http.zig").prepareNativeSourceCheckpointTransfer(
                self.group,
                self.token,
                a,
                row,
                self.internal_service_secret,
                self.internal_service_issuer,
                .transfer,
                request,
            );
        }

        pub fn statementRounds(self: *Owner) *Service.SplitRounds {
            return &self.group.split_rounds;
        }

        pub fn checkMountedSuccessorActivation(self: *Owner, generation: u64, request: Request) !void {
            if (try self.statementLeaderTerm(request) != generation) return error.NotLeader;
            try self.ensureLinearizableReadWithContext(request);
            if (!try self.group.mountedSuccessorReady()) return error.TableTopologyProtocolUpgradeRequired;
        }

        pub fn ensureMountedSuccessorActivation(self: *Owner, request: Request) !void {
            try self.checkMountedSuccessorActivation(self.token.generation, request);
        }

        fn step(group: *Group, credentials: auth.Config, cursor: *Service.ActivationCursor, cancellation: @import("antfly_local_sources").api_operation.CancellationToken) !void {
            var owner = forWork(group, try group.acquireWork(), credentials);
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
            try catalog_http.runCatalogRequest(void, self.group, request, publish, .{ self, command, request });
        }

        fn publish(self: *Owner, command: storage.TransitionCommand, request: Request) !void {
            const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
            try self.publishAtWorkCut(command, request, entropy.interface().int(u128) | 1);
        }

        fn publishAtWorkCut(self: *Owner, command: storage.TransitionCommand, request: Request, request_id: u128) !void {
            // A concurrent store report can win the slot after a wide
            // capture. Only PrefixChanged from publishWork proves that a
            // different value won. Keep the immutable command, work token
            // and request ID, and reacquire quorum authority for each try.
            var attempt: usize = 0;
            while (true) : (attempt += 1) {
                try request.ensureActive();
                try self.group.ensureStatementReady(self.token);
                try request.ensureActive();
                const receipt = self.group.publishWork(self.token, request_id, command) catch |err| {
                    if (err != error.PrefixChanged or attempt >= 2) return err;
                    switch (command) {
                        .prepare_statement_timeline, .activate_statement_timeline => continue,
                        .stage_statement_page => |page| if ((try @import("storage/statement_evidence.zig").Page.read(page)).vector.kind == .activation) continue,
                        else => {},
                    }
                    return err;
                };
                // An apply failure or uncertain outcome goes back to the
                // durable recovery cursor. Never repeat an accepted write.
                _ = try self.group.waitForApplied(receipt);
                return;
            }
        }
    };
}

test "statement recovery rechecks QuePaxa authority only after losing a catalog slot" {
    const Command = @import("storage/mod.zig").TransitionCommand;
    const token = WorkToken{ .group = 1, .node = 2, .generation = 3, .incarnation = @splat(4), .engine = .quepaxa };
    const Group = struct {
        checks: usize = 0,
        submissions: usize = 0,
        waits: usize = 0,
        conflicts: usize = 1,
        lose_work: bool = false,
        cancel: bool = false,
        uncertain: bool = false,
        apply_failure: bool = false,
        stop: std.atomic.Value(bool) = .init(false),

        fn ensureStatementReady(self: *@This(), current: WorkToken) !void {
            try std.testing.expectEqualDeep(token, current);
            self.checks += 1;
            if (self.lose_work and self.checks > 1) return error.NotLeader;
        }

        fn publishWork(self: *@This(), current: WorkToken, id: u128, command: Command) !u64 {
            try std.testing.expectEqualDeep(token, current);
            try std.testing.expectEqual(7, id);
            try std.testing.expectEqualStrings("capture", command.prepare_statement_timeline);
            self.submissions += 1;
            if (self.uncertain) return error.QuorumUnavailable;
            if (self.cancel) self.stop.store(true, .release);
            if (self.submissions <= self.conflicts) return error.PrefixChanged;
            return 11;
        }

        fn waitForApplied(self: *@This(), receipt: u64) !u64 {
            self.waits += 1;
            try std.testing.expectEqual(11, receipt);
            if (self.apply_failure) return error.PrefixChanged;
            return receipt;
        }

        fn run(self: *@This()) !void {
            var owner: StatementOwner(@This()) = .{
                .group = self,
                .token = token,
                .metadata_group_id = token.group,
                .alloc = std.testing.allocator,
                .internal_service_secret = "",
                .internal_service_issuer = "",
            };
            try owner.publishAtWorkCut(.{ .prepare_statement_timeline = "capture" }, .{ .cancellation = .fromAtomic(&self.stop) }, 7);
        }
    };

    var success: Group = .{};
    try success.run();
    try std.testing.expectEqual(2, success.checks);
    try std.testing.expectEqual(2, success.submissions);
    try std.testing.expectEqual(1, success.waits);
    var stale: Group = .{ .lose_work = true };
    try std.testing.expectError(error.NotLeader, stale.run());
    try std.testing.expectEqual(1, stale.submissions);
    var stopped: Group = .{ .cancel = true };
    try std.testing.expectError(error.Canceled, stopped.run());
    try std.testing.expectEqual(1, stopped.checks);
    var busy: Group = .{ .conflicts = 5 };
    try std.testing.expectError(error.PrefixChanged, busy.run());
    try std.testing.expectEqual(3, busy.submissions);
    var unknown: Group = .{ .uncertain = true };
    try std.testing.expectError(error.QuorumUnavailable, unknown.run());
    try std.testing.expectEqual(1, unknown.submissions);
    var accepted: Group = .{ .conflicts = 0, .apply_failure = true };
    try std.testing.expectError(error.PrefixChanged, accepted.run());
    try std.testing.expectEqual(1, accepted.submissions);
    try std.testing.expectEqual(1, accepted.waits);
}
