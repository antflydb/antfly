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
const transport = @import("../raft/transport/mod.zig");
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

    fn enforce(self: *ServiceAuth, ctx: *httpx.Context, next: *httpx.Next) !httpx.Response {
        const path = ctx.request.uri.path;
        if (ctx.request.method == .GET and (std.mem.eql(u8, path, "/healthz") or std.mem.eql(u8, path, "/readyz"))) return next.call(ctx);
        if (self.restore) |restore| {
            if (@import("../api/http_routes.zig").isPublicRestorePath(path)) {
                if (!restore.available(restore.ptr)) {
                    try ctx.setHeader("Retry-After", "1");
                    try ctx.setHeader("X-Antfly-Metadata-Not-Leader", "true");
                    return ctx.status(503).json(.{ .@"error" = "metadata restore owner unavailable" });
                }
                // The mounted generated route enforces normal public API authorization.
                return next.call(ctx);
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

pub const Server = struct {
    pub const Host = hosted.Host(3);
    const Self = @This();
    const SchemaScope = struct { metadata_incarnation: [32]u8 };
    pub const Address = struct { host: []const u8, port: u16 };

    alloc: std.mem.Allocator,
    host: *Host,
    admin: routes.MetadataHttpServer,
    registration: @import("node_operations.zig").RegistrationBackend,
    http_server: httpx.Server,
    admin_listener: httpx.ListenerTask,
    peer_listener: transport.HttpxRuntime,
    service_auth: ServiceAuth,
    ready: std.atomic.Value(bool) = .init(false),
    ranked_gate: ?*ranked.Gate = null,
    schema_reconciliation: schema_coordinator.Coordinator = .{},
    scope_retirement_cursor: u64 = 0,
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
            .alloc = a,
            .host = host,
            .ranked_gate = gate,
            .admin = routes.MetadataHttpServer.init(a, .{
                // ServiceAuth.enforce verifies both the primary and any
                // rotating verifier before routing preparation requests.
                .internal_service_auth_capability = auth.capability(.enforce, credentials.verification_secret != null),
                .setting_authority_secret = credentials.setting_authority_secret,
                .setting_authority_issuer = credentials.setting_authority_issuer,
            }, catalog_http.adminSource(&host.voter.catalog)),
            .registration = catalog_http.nodeRegistrationBackend(&host.voter.catalog),
            .http_server = httpx.Server.initWithConfig(a, io, .{ .host = admin.host, .port = admin.port }),
            .admin_listener = undefined,
            .peer_listener = undefined,
            .service_auth = credentials,
        };
        errdefer self.admin.deinit();
        errdefer self.http_server.deinit();
        try self.http_server.use(httpx.Middleware.bind("catalog-internal-service-auth", &self.service_auth, ServiceAuth.enforce));
        try self.http_server.get("/healthz", httpx.Handler.bind(self, health));
        try self.http_server.get("/readyz", httpx.Handler.bind(self, readiness));
        if (gate != null) try self.http_server.post("/internal/v1/catalog/ranked-sql", httpx.Handler.bind(self, rankedControl));
        try self.admin.registerAuthoritativeRoutingReads(&self.http_server);
        try self.admin.registerCatalogCompatibilityReads(&self.http_server);
        try self.admin.registerLinearizableAdminSnapshot(&self.http_server);
        try self.admin.registerProvisioningSnapshot(&self.http_server);
        try self.admin.registerRestoreStagingAuthority(&self.http_server);
        try self.admin.registerCatalogSnapshotTransfer(&self.http_server);
        try routes.MetadataHttpServer.registerNodeRegistrationBackend(&self.http_server, &self.registration);
        try self.admin.registerNodeLifecycle(&self.http_server);
        try self.admin.registerStoreReadiness(&self.http_server);
        try self.admin.registerStoreReporting(&self.http_server);
        try self.admin.registerSchemaProgress(&self.http_server);
        try self.admin.registerSystemCatalog(&self.http_server);
        try self.admin.registerSchemaValidation(&self.http_server);
        try self.admin.registerTableRetirement(&self.http_server);
        try self.admin.registerScopeRetirement(&self.http_server);
        try self.admin.registerCatalogPublicationChecks(&self.http_server);
        try self.admin.registerCatalogHeads(&self.http_server);
        try self.admin.registerRuntimeTopology(&self.http_server);
        try self.admin.registerStatus(&self.http_server);
        try self.admin.registerTableLifecycleMutations(&self.http_server);
        try self.admin.registerTableDefinitionMutations(&self.http_server);
        try self.admin.registerTableMerge(&self.http_server);
        if (credentials.restore) |restore| try restore.register(restore.ptr, &self.http_server);
        self.peer_listener = try transport.HttpxRuntime.startQuePaxa(a, io, host.router.executor(), peer.host, peer.port, host.voter.catalog.peer.config.max_frame_bytes);
        errdefer self.peer_listener.deinitWithTimeout(0) catch {};
        self.admin_listener = httpx.ListenerTask.init(&self.http_server);
        try self.admin_listener.start();
        return self;
    }

    pub fn activate(self: *Self) !void {
        try self.host.activate();
        self.ready.store(true, .release);
    }

    pub fn baseUri(self: *Self, a: std.mem.Allocator) ![]u8 {
        const address = self.http_server.boundAddress() orelse return error.AddressNotAvailable;
        return std.fmt.allocPrint(a, "http://{f}", .{address});
    }

    pub fn runtimeFailure(self: *Self) ?anyerror {
        return self.admin_listener.runtimeFailure() orelse self.peer_listener.listener.runtimeFailure();
    }

    pub fn reconcileSchema(self: *Self, now_ns: u64) !void {
        // Every activated voter may compute a decision. Publication is
        // admitted against the exact catalog cut and job revision.
        _ = try self.schema_reconciliation.step(self.alloc, self.host.profile.group, self, now_ns);
    }

    pub fn reconcileScopeRetirement(self: *Self) !void {
        if (!self.ready.load(.acquire)) return;
        const source = self.admin.source;
        const driver: @import("../api/scope_retirement_coordinator.zig").CatalogDriver = .{
            .alloc = self.alloc,
            .io = self.host.voter.catalog.peer.io,
            .source = source.ptr,
            .call = source.vtable.system_catalog orelse return error.UnsupportedOperation,
            .group = self.host.profile.group,
        };
        self.scope_retirement_cursor = try driver.step(self.scope_retirement_cursor, .{
            .deadline_ns = time.monotonicNs() +| std.time.ns_per_s,
            .setting_admin = true,
            .schema_validation_authority = true,
        });
    }

    pub fn reconcileWorkOwnership(self: *Self, now_ns: u64) !?@import("job_state.zig").WorkToken {
        if (!self.ready.load(.acquire)) return null;
        return self.work_coordinator.step(&self.host.voter.catalog, now_ns);
    }

    pub fn runWorkOwnership(self: *Self, io: std.Io) void {
        const restore = self.service_auth.restore;
        defer if (restore) |worker| worker.update(worker.ptr, null) catch {};
        var generation: ?u64 = null;
        var last_error: ?anyerror = null;
        var last_restore_error: ?anyerror = null;
        while (true) {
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
                if (generation != token.generation)
                    std.log.info("QuePaxa metadata work assigned node={d} generation={d}", .{ token.node, token.generation });
                generation = token.generation;
            } else if (generation) |previous| {
                std.log.info("QuePaxa metadata work suspended generation={d}", .{previous});
                generation = null;
            }
            std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
        }
    }

    pub fn runSplitReconciliation(self: *Self, io: std.Io, allocation: @import("reconciler.zig").Reconciler.Config) void {
        const splitting = @import("quepaxa_split_reconciliation.zig");
        var config = allocation;
        config.automatic_split_backend = .quepaxa;
        var planner = @import("reconciler.zig").Reconciler.initWithConfig(self.alloc, config);
        defer planner.deinit();
        const catalog = &self.host.voter.catalog;
        var cursor: splitting.Reconciler = .{};
        var last_admission_error: ?anyerror = null;
        var last_error: ?anyerror = null;
        while (true) {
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
                            std.log.warn("QuePaxa automatic split admission deferred err={s}", .{@errorName(err)});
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
        while (true) {
            Owner.step(group, self.service_auth.primary, &cursor) catch |err| {
                if (err == error.Canceled or err == error.Cancelled) return;
                if (err != error.NotLeader and err != error.PrefixChanged and (last_error == null or last_error.? != err))
                    std.log.warn("QuePaxa statement activation deferred err={s}", .{@errorName(err)});
                last_error = err;
                std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
                continue;
            };
            last_error = null;
            std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
        }
    }

    pub fn runOnlineMergeReconciliation(self: *Self, io: std.Io) void {
        const catalog = &self.host.voter.catalog;
        var reconciliation: @import("quepaxa_online_merge.zig").Reconciler = .{};
        var last_error: ?anyerror = null;
        while (true) {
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

    pub fn runSuccessorReconciliation(self: *Self, io: std.Io) void {
        const catalog = &self.host.voter.catalog;
        const client: successor_reconciliation.Client = .{
            .executor = catalog.peer.transport,
            .service = self.service_auth.primary,
            .setting_secret = self.service_auth.setting_authority_secret.?,
            .setting_issuer = self.service_auth.setting_authority_issuer.?,
        };
        var cursor: successor_reconciliation.Reconciler = .{};
        var last_error: ?anyerror = null;
        while (true) {
            if (self.reconcileSuccessorStep(&cursor, client)) {
                last_error = null;
            } else |err| {
                if (err == error.Canceled) return;
                if (err != error.NotLeader and (last_error == null or last_error.? != err))
                    std.log.warn("QuePaxa voter replacement deferred err={s}", .{@errorName(err)});
                last_error = err;
            }
            std.Io.sleep(io, .fromSeconds(1), .awake) catch return;
        }
    }

    fn reconcileSuccessorStep(self: *Self, cursor: *successor_reconciliation.Reconciler, client: successor_reconciliation.Client) !void {
        const catalog = &self.host.voter.catalog;
        try cursor.step(catalog, try catalog.acquireWork(), client, self.host.profile.repair_placements, self.host.profile.repair_failed_stores);
    }

    pub fn currentAuthority(self: *const Self) !?SchemaScope {
        if (!self.ready.load(.acquire)) return null;
        return .{ .metadata_incarnation = self.host.profile.incarnation };
    }

    pub fn systemCatalog(self: *Self, a: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const source = self.admin.source;
        return (source.vtable.system_catalog orelse return error.UnsupportedOperation)(source.ptr, a, context, call);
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

        fn step(group: *Group, credentials: auth.Config, cursor: *Service.ActivationCursor) !void {
            var owner = Owner{
                .group = group,
                .token = try group.acquireWork(),
                .metadata_group_id = group.peer.log.config.group,
                .alloc = group.peer.alloc,
                .internal_service_secret = credentials.secret,
                .internal_service_issuer = credentials.issuer,
            };
            try Service.resumeStatementFor(&owner, cursor, .{ .ptr = &owner, .deliver = deliver }, .none);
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
            try self.group.ensureStatementReady(self.token);
            const entropy: std.Random.IoSource = .{ .io = self.group.peer.io };
            const receipt = try self.group.publishWork(self.token, entropy.interface().int(u128) | 1, command);
            _ = try self.group.waitForApplied(receipt);
        }
    };
}
