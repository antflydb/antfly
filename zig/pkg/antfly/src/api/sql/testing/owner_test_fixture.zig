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

//! Mounted SQL primary-key rewrite, including metadata-owned donor routing.
const std = @import("std");
const platform = @import("antfly_platform");
const metadata_runtime = @import("../../../metadata/runtime.zig");
const metadata_table_manager = @import("../../../metadata/table_manager.zig");
const data_runtime = @import("../../../data/runtime.zig");
const raft = @import("../../../raft/mod.zig");
const executor_mod = @import("../../../raft/transport/std_http_executor.zig");
const http = @import("../../../raft/transport/http_common.zig");
const table_catalog = @import("../../table_catalog.zig");
const table_router = @import("../../table_router.zig");
const http_server = @import("../../http_server.zig");
const test_helpers = @import("../../../public_test_helpers.zig");
const usermgr = @import("../../../usermgr/mod.zig");
const casbin = @import("antfly_casbin");

const internal_secret = "pk-rewrite-e2e-internal-service-secret-v1";
const trusted_secret = "pk-rewrite-e2e-trusted-principal-secret-v1";
const issuer = "pk-rewrite-e2e";

pub fn tenantToken(a: std.mem.Allocator, selected: []const u8, members: []const []const u8) ![]u8 {
    return tenantTokenAt(a, selected, members, 1);
}

pub fn tenantTokenAt(a: std.mem.Allocator, selected: []const u8, members: []const []const u8, revision: u64) ![]u8 {
    const now: i64 = @intCast(@divFloor(platform.time.realtimeNs(), std.time.ns_per_s));
    const claims = try std.json.Stringify.valueAlloc(a, .{
        .iss = issuer,
        .sub = "customer",
        .principal_kind = "user",
        .aud = "antfly:tenant",
        .metadata = .{ .tenant_id = selected, .tenant_ids = members },
        .auth_revision = revision,
        .iat = now,
        .exp = now + 300,
        .operations = [_][]const u8{"read"},
        .tables = [_][]const u8{"tenant_docs"},
    }, .{});
    defer a.free(claims);
    return test_helpers.encodeTrustedPrincipalToken(a, trusted_secret, claims);
}

/// The fixture is the cluster administrator for this disposable deployment.
/// Registration only advertises a key; it must not silently approve a root.
/// Use the real signed enrollment and Raft apply path before campaigns need it.
fn enrollOwnedTestRoot(ctx: *Context, root_dir: []const u8) !void {
    const local = @import("antfly_local_sources");
    const enrollment = @import("../../../metadata/store_root_enrollment.zig");
    const root = try local.storage_db_root_signing_identity.load(ctx.alloc, ctx.io, root_dir);
    const registration = ctx.data.store_registration orelse return error.StoreRegistrationUnavailable;
    const identity: enrollment.Identity = .{
        .metadata_incarnation = try ctx.metadata.server.svc.metadataIncarnation() orelse return error.MetadataIncarnationUnavailable,
        .node_id = registration.node_id,
        .store_id = registration.store_id,
        .root_incarnation = root.root_incarnation,
        .public_key = root.public_key,
    };
    const source = http_server.StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
    const context: local.api_operation.RequestContext = .{ .setting_admin = true, .deadline_ns = platform.time.monotonicNs() +| 15 * std.time.ns_per_s };
    const response = source.systemCatalog(ctx.alloc, context, .{ .store_root_enroll = try enrollment.Request.sign(identity, root.seed) }) catch |err| switch (err) {
        error.MetadataMutationOutcomeUnknown => null,
        else => return err,
    };
    if (response) |bytes| ctx.alloc.free(bytes);
    // Unknown admission is observed, not replayed or assumed successful.
    const observed = try source.systemCatalog(ctx.alloc, context, .{ .store_root_enrollment_status = identity });
    defer ctx.alloc.free(observed);
    var confirmed = try std.json.parseFromSlice(enrollment.Identity, ctx.alloc, observed, .{});
    defer confirmed.deinit();
    try std.testing.expectEqualDeep(identity, confirmed.value);
}

/// Wait on the same read-only ownership proof ALTER consumes, never retry an
/// admitted mutation or manufacture a publication receipt in the fixture.
pub fn waitRelationPublication(alloc: std.mem.Allocator, io: std.Io, metadata: *metadata_runtime.Server, name: []const u8) !void {
    const domain = @import("antfly_local_sources").system_catalog_domain;
    const source = http_server.StatusSource.fromMetadataHttpService(metadata.server.svc);
    const lookup: domain.ResolveMany = .{
        .relations = &.{.{ .database = "default", .namespace = "public", .name = name }},
        .include_query_definitions = true,
    };
    const deadline = platform.time.monotonicNs() +| 15 * std.time.ns_per_s;
    while (platform.time.monotonicNs() < deadline) {
        const bytes = source.systemCatalog(alloc, .{ .deadline_ns = deadline }, .{ .resolve_many = lookup }) catch |err| switch (err) {
            error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady => {
                try io.sleep(.fromMilliseconds(20), .awake);
                continue;
            },
            else => return err,
        };
        defer alloc.free(bytes);
        var snapshot = try std.json.parseFromSlice(domain.ResolvedMany, alloc, bytes, .{});
        defer snapshot.deinit();
        try snapshot.value.validateRelations(lookup);
        if (snapshot.value.relations[0] == null) return error.MissingSourceRelation;
        return;
    }
    return error.CatalogPublicationNotReady;
}

pub fn basicAuthorization(alloc: std.mem.Allocator, username: []const u8, password: []const u8) ![]u8 {
    const raw = try std.fmt.allocPrint(alloc, "{s}:{s}", .{ username, password });
    defer alloc.free(raw);
    const encoded = try alloc.alloc(u8, std.base64.standard.Encoder.calcSize(raw.len));
    defer alloc.free(encoded);
    _ = std.base64.standard.Encoder.encode(encoded, raw);
    return std.fmt.allocPrint(alloc, "Basic {s}", .{encoded});
}

/// A progress failure is terminal to the campaign. Retain its origin before
/// the asynchronous driver stores only the error identity for checkDrivers.
fn progressFailure(lane: []const u8, err: anyerror, trace: ?*std.builtin.StackTrace) anyerror {
    std.debug.print("mounted SQL progress lane={s} failed error={s}\n", .{ lane, @errorName(err) });
    if (trace) |value| std.debug.dumpErrorReturnTrace(value);
    return err;
}

fn metadataRaft(ptr: *anyopaque) !void {
    const server: *metadata_runtime.Server = @ptrCast(@alignCast(ptr));
    server.runRaftRoundOnly() catch |err| return progressFailure("metadataRaft/runRaftRoundOnly", err, @errorReturnTrace());
}
fn metadataControl(ptr: *anyopaque) !void {
    const server: *metadata_runtime.Server = @ptrCast(@alignCast(ptr));
    server.runControlRoundOnly() catch |err| {
        // Match the production metadata supervisor's idempotent control-loop
        // deferrals; request completion and mutation retries stay strict.
        if (!metadata_runtime.isExpectedControlRoundError(err))
            return progressFailure("metadataControl/runControlRoundOnly", err, @errorReturnTrace());
    };
    server.runCdcRound() catch |err| {
        if (!metadata_runtime.isExpectedControlRoundError(err))
            return progressFailure("metadataControl/runCdcRound", err, @errorReturnTrace());
    };
}
fn dataRaft(ptr: *anyopaque) !void {
    const server: *data_runtime.DataServer = @ptrCast(@alignCast(ptr));
    // Use the production ticker's transient classification, as the
    // deterministic-runtime seam intends; anything else stays terminal.
    server.runRaftProgressRoundOnly() catch |err| return progressFailure("dataRaft/runRaftProgressRoundOnly", err, @errorReturnTrace());
}
fn dataControl(ptr: *anyopaque) !void {
    const server: *data_runtime.DataServer = @ptrCast(@alignCast(ptr));
    server.runControlRoundOnly() catch |err| return progressFailure("dataControl/runControlRoundOnly", err, @errorReturnTrace());
}

pub fn request(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, suffix: []const u8, method: http.Method, body: ?[]const u8) !http.HttpResponse {
    return requestWithTimeout(alloc, transport, headers, base, suffix, method, body, if (method == .GET) 1_000 else null);
}
/// Constraint status GETs can race an ownership change. Re-read within the
/// caller's deadline without resubmitting the index or table command.
pub fn retryConstraintStatus(status: u16) bool {
    return status == 409 or status == 503 or status == 504;
}

pub fn requestWithTimeout(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, suffix: []const u8, method: http.Method, body: ?[]const u8, timeout_ms: ?u32) !http.HttpResponse {
    const uri = try std.fmt.allocPrint(alloc, "{s}{s}", .{ base, suffix });
    defer alloc.free(uri);
    // The transport owns Authorization separately and strips it from ordinary
    // headers; keep the Basic credential on its canonical request field.
    const authorization = if (headers.len > 0 and std.ascii.eqlIgnoreCase(headers[0].name, "authorization")) headers[0].value else null;
    return transport.execute(alloc, .{ .method = method, .uri = uri, .authorization = authorization, .headers = if (authorization != null) headers[1..] else headers, .content_type = if (body == null) null else "application/json", .body = body orelse "", .timeout_ms = timeout_ms });
}
pub fn sql(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, statement: []const u8) !http.HttpResponse {
    const body = try std.json.Stringify.valueAlloc(alloc, .{ .statement = statement }, .{});
    defer alloc.free(body);
    return request(alloc, transport, headers, base, "/db/v1/sql", .POST, body);
}
pub fn table(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, name: []const u8) !http.HttpResponse {
    const suffix = try std.fmt.allocPrint(alloc, "/db/v1/tables/{s}", .{name});
    defer alloc.free(suffix);
    return request(alloc, transport, headers, base, suffix, .GET, null);
}
pub fn batch(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, name: []const u8, body: []const u8) !http.HttpResponse {
    const suffix = try std.fmt.allocPrint(alloc, "/db/v1/tables/{s}/batch", .{name});
    defer alloc.free(suffix);
    return request(alloc, transport, headers, base, suffix, .POST, body);
}
pub fn document(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, name: []const u8, key: []const u8) !http.HttpResponse {
    const suffix = try std.fmt.allocPrint(alloc, "/db/v1/tables/{s}/documents/{s}", .{ name, key });
    defer alloc.free(suffix);
    return request(alloc, transport, headers, base, suffix, .GET, null);
}
pub fn job(alloc: std.mem.Allocator, transport: http.RequestExecutor, headers: []const http.RequestHeader, base: []const u8, id: []const u8) !http.HttpResponse {
    const suffix = try std.fmt.allocPrint(alloc, "/db/v1/restore/jobs/{s}", .{id});
    defer alloc.free(suffix);
    return request(alloc, transport, headers, base, suffix, .GET, null);
}
pub fn field(value: std.json.Value, name: []const u8) !std.json.Value {
    if (value != .object) return error.UnexpectedSqlResponse;
    return value.object.get(name) orelse error.UnexpectedSqlResponse;
}
pub fn sqlInteger(value: std.json.Value) !i64 {
    return switch (value) {
        .integer => |number| number,
        .number_string, .string => |number| std.fmt.parseInt(i64, number, 10),
        else => error.UnexpectedSqlResponse,
    };
}

pub fn waitForDonorRoute(alloc: std.mem.Allocator, io: std.Io, metadata: *metadata_runtime.Server, data: *data_runtime.DataServer, table_id: u64) !void {
    const public_server = metadata.server.owned_public_http_server orelse return error.MissingMetadataPublicApi;
    const router = public_server.cfg.session_router orelse return error.MissingDonorRouter;
    const catalog = table_catalog.CatalogSource.fromMetadataHttpService(metadata.server.svc);
    const reader = if (data.http_server) |*server| server.table_reads orelse return error.MissingOwnerReadSource else return error.MissingOwnerReadSource;
    var last_status_error: ?anyerror = null;
    var last_read_error: ?anyerror = null;
    var no_route: usize = 0;
    for (0..300) |_| {
        data.runStoreStatusRoundOnly() catch |err| {
            last_status_error = err;
        };
        var snapshot = try metadata.server.svc.adminSnapshot();
        defer metadata.server.svc.freeAdminSnapshot(&snapshot);
        const range = for (snapshot.ranges) |entry| {
            if (entry.table_id == table_id) break entry;
        } else {
            try io.sleep(.fromMilliseconds(20), .awake);
            continue;
        };
        const physical_name = for (snapshot.tables) |entry| {
            if (entry.table_id == table_id) break entry.name;
        } else {
            try io.sleep(.fromMilliseconds(20), .awake);
            continue;
        };
        const resolved = try table_router.resolveGroupRoute(alloc, catalog, router, range.group_id, .prefer_leader);
        if (resolved) |value| {
            var route = value;
            defer route.deinit(alloc);
            switch (route) {
                .remote => |remote| if (remote.node_id == 9) {
                    const observed = reader.lookup(alloc, physical_name, range.start_key, .{
                        .relational_topology_json = "{\"mode\":\"identity\"}",
                        .execution_deadline_ns = platform.time.monotonicNs() +| 500 * std.time.ns_per_ms,
                    }, .read_index) catch |err| {
                        last_read_error = err;
                        try io.sleep(.fromMilliseconds(20), .awake);
                        continue;
                    };
                    if (observed) |value_response| {
                        var response = value_response;
                        defer response.deinit(alloc);
                        const Identity = struct { namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace };
                        var identity = try std.json.parseFromSlice(Identity, alloc, response.json, .{ .ignore_unknown_fields = true });
                        defer identity.deinit();
                        if (identity.value.namespace.table_id == table_id and identity.value.namespace.shard_id == metadata_table_manager.rangeDocIdentityShardId(range) and identity.value.namespace.range_id == metadata_table_manager.rangeDocIdentityRangeId(range)) return;
                    }
                },
                .local => {},
            }
        }
        no_route += 1;
        try io.sleep(.fromMilliseconds(20), .awake);
    }
    std.debug.print("PK donor/owner readiness unavailable table={d} no_route={d} last_status_error={s} last_read_error={s}\n", .{ table_id, no_route, if (last_status_error) |err| @errorName(err) else "none", if (last_read_error) |err| @errorName(err) else "none" });
    return error.DonorRouteUnavailable;
}

pub const Context = struct {
    root: []const u8 = "",
    alloc: std.mem.Allocator,
    io: std.Io,
    metadata: *metadata_runtime.Server,
    data: *data_runtime.DataServer,
    transport: http.RequestExecutor,
    headers: []const http.RequestHeader,
    admin_headers: []const http.RequestHeader,
    reader_headers: []const http.RequestHeader,
    metadata_uri: []const u8,
    base: []const u8,
    progress: [4]*raft.ManagedProgressDriver,

    /// Authenticated private transport for mounted owner campaigns. These
    /// credentials belong only to this disposable fixture deployment.
    pub fn internalDataClient(self: *const Context) @import("../../http_client.zig").ApiHttpClient {
        var value = @import("../../http_client.zig").ApiHttpClient.init(self.alloc, self.transport);
        _ = value.withInternalServiceAuth(internal_secret, issuer);
        return value;
    }

    pub fn catalogClient(self: *const Context) @import("../../../metadata/http_client.zig").MetadataHttpClient {
        var value = @import("../../../metadata/http_client.zig").MetadataHttpClient.init(self.alloc, self.transport);
        _ = value.withInternalServiceAuth(internal_secret, issuer);
        _ = value.withSettingAuthority(trusted_secret, issuer);
        return value;
    }

    pub fn readCatalogBody(self: *const Context, alloc: std.mem.Allocator, input: @import("../../../system_catalog/server_call.zig").Call, remaining_ms: u32) ![]u8 {
        var client = self.catalogClient();
        client.alloc = alloc;
        const response = try client.readSystemCatalog(self.metadata_uri, input, remaining_ms, null);
        return response.body;
    }

    pub fn createDataVoter(self: *const Context, node: u64) !*@import("../../hosted_self_fk_integration_test.zig").DataPeer {
        const peer = @import("../../hosted_self_fk_integration_test.zig").DataPeer;
        return peer.create(self.alloc, platform.allocator.processAllocator(self.alloc), self.io, self.root, self.metadata_uri, node, trusted_secret, internal_secret, issuer);
    }

    pub fn checkDrivers(self: *const Context) !void {
        // A slow durable round is a readiness observation, not a failed owner.
        // Let the same owner finish within each request's bounded deadline;
        // restarting or abandoning it at the health threshold loses evidence.
        for (self.progress) |driver| try driver.checkFailure();
    }
};

/// Observe the serving owner's schema as well as metadata publication. A
/// routing/catalog read alone does not prove data-owner propagation finished.
pub const ServingSchema = struct { table_id: u64, version: u32 };

pub fn waitServingSchema(ctx: *Context, name: []const u8, minimum: u32) !ServingSchema {
    return waitServingSchemaInScope(ctx, "default", "public", name, minimum);
}

pub fn waitServingSchemaInScope(ctx: *Context, database: []const u8, namespace: []const u8, name: []const u8, minimum: u32) !ServingSchema {
    const domain = @import("antfly_local_sources").system_catalog_domain;
    const lookup: domain.ResolveMany = .{ .relations = &.{.{ .database = database, .namespace = namespace, .name = name }}, .include_query_definitions = true };
    const metadata = http_server.StatusSource.fromMetadataHttpService(ctx.metadata.server.svc);
    const reader = ctx.data.http_server.?.table_reads orelse return error.MissingOwnerReadSource;
    const deadline = platform.time.monotonicNs() +| 15 * std.time.ns_per_s;
    var metadata_version: ?u32 = null;
    var serving_version: ?u32 = null;
    var read_error: ?anyerror = null;
    while (platform.time.monotonicNs() < deadline) {
        try ctx.checkDrivers();
        const bytes = metadata.systemCatalog(ctx.alloc, .{ .deadline_ns = deadline }, .{ .resolve_many = lookup }) catch |err| switch (err) {
            error.CatalogPublicationProofPending, error.CatalogOccupancyNotReady => {
                try ctx.io.sleep(.fromMilliseconds(20), .awake);
                continue;
            },
            else => return err,
        };
        defer ctx.alloc.free(bytes);
        var resolved = try std.json.parseFromSlice(domain.ResolvedMany, ctx.alloc, bytes, .{});
        defer resolved.deinit();
        try resolved.value.validateRelations(lookup);
        if (resolved.value.relations[0]) |relation| {
            metadata_version = relation.owner.schema_version;
            if (relation.owner.schema_version >= minimum) {
                const observed = reader.lookup(ctx.alloc, relation.table.name, "", .{
                    .relational_topology_json = "{\"mode\":\"public_schema\"}",
                    .execution_deadline_ns = deadline,
                }, .read_index) catch |err| switch (err) {
                    error.GroupLeaderUnavailable, error.LeaderUnavailable, error.NotLeader, error.UnknownGroup, error.ReadIndexTimeout, error.Timeout, error.ReadUnavailable, error.StorageReadTemporarilyUnavailable, error.StorageBusy, error.TableNotFound, error.IntegrityCatalogChanged, error.CatalogRoutingUnavailable, error.TopologyChanged => retry: {
                        read_error = err;
                        break :retry null;
                    },
                    else => return err,
                };
                if (observed) |value| {
                    var response = value;
                    defer response.deinit(ctx.alloc);
                    var public = try std.json.parseFromSlice([]const u8, ctx.alloc, response.json, .{});
                    defer public.deinit();
                    var schema = try std.json.parseFromSlice(struct { version: u32 }, ctx.alloc, public.value, .{ .ignore_unknown_fields = true });
                    defer schema.deinit();
                    serving_version = schema.value.version;
                    read_error = null;
                    if (schema.value.version == relation.owner.schema_version) return .{ .table_id = relation.owner.table_id, .version = schema.value.version };
                }
            }
        }
        try ctx.io.sleep(.fromMilliseconds(20), .awake);
    }
    std.debug.print("serving schema timeout table={s}.{s}.{s} minimum={d} metadata={?d} serving={?d} read_error={?} catch_up_started={d} catch_up_completed={d} catch_up_failed={d}\n", .{ database, namespace, name, minimum, metadata_version, serving_version, read_error, ctx.data.provisioned_startup_catch_up_started.load(.acquire), ctx.data.provisioned_startup_catch_up_completed.load(.acquire), ctx.data.provisioned_startup_catch_up_failed.load(.acquire) });
    return error.SqlOwnerSchemaTimeout;
}

/// Campaigns that observe an admitted scope across restart hold the
/// background scope coordinator before any server maintenance can run.
/// Metadata starts its supervisor in start(). Data creates its API there
/// and schedules maintenance later from the control driver.
fn holdScopeRetirement(comptime Campaign: type, server: ?*http_server.ApiHttpServer) void {
    if (!@hasDecl(Campaign, "hold_scope_retirement") or !Campaign.hold_scope_retirement) return;
    if (server) |api| api.fk_publication_test_control.scope_retirement_paused.store(true, .release);
}

pub fn run(comptime Campaign: type) !void {
    return runWithState(Campaign, .{});
}

/// Deny only producer-side plan access; the receiving native owner retains
/// its independently authorized source. Bind before requests can be dispatched.
fn forbidProducerPlanReads(data: *data_runtime.DataServer, storage: *?http_server.StatusSource.VTable) void {
    const Guard = struct {
        fn forbidden(_: *anyopaque, _: std.mem.Allocator, _: [16]u8, _: @import("antfly_local_sources").api_operation.RequestContext) !?[]u8 {
            return error.TestUnexpectedResult;
        }
    };
    const api = &data.http_server.?;
    storage.* = api.source.vtable.*;
    storage.*.?.get_restore_staging = Guard.forbidden;
    api.source.vtable = &storage.*.?;
}

/// Runtime campaign data avoids compiling the same mounted owner and restart
/// machinery once per original contract. Each run still owns isolated roots.
pub fn runWithState(comptime Campaign: type, initial: Campaign) !void {
    var campaign = initial;
    const alloc = std.testing.allocator;
    const process_alloc = platform.allocator.processAllocator(alloc);
    const rewrite_username = "pk-rewriter";
    const rewrite_password = "pk-rewrite-durable-password";
    var auth_store = usermgr.MemoryStore.init(alloc);
    defer auth_store.deinit();
    var policy_store = casbin.MemoryAdapter.init(alloc);
    defer policy_store.deinit();
    var auth_manager = try usermgr.UserManager.init(alloc, auth_store.iface(), try usermgr.initDefaultEnforcer(alloc, policy_store.iface()));
    defer auth_manager.deinit();
    var rewrite_permission = try usermgr.Permission.initOwned(alloc, .table, "*", .admin);
    defer rewrite_permission.deinit(alloc);
    var rewrite_user = try auth_manager.createUser(rewrite_username, rewrite_password, &.{rewrite_permission});
    defer rewrite_user.deinit(alloc);
    var reader_permission = try usermgr.Permission.initOwned(alloc, .table, "*", .read);
    defer reader_permission.deinit(alloc);
    var reader_user = try auth_manager.createUser("pk-reader", "pk-reader-durable-password", &.{reader_permission});
    defer reader_user.deinit(alloc);
    if (@hasDecl(Campaign, "configureAuth")) try Campaign.configureAuth(&auth_manager);
    const rewrite_authorization = try basicAuthorization(alloc, rewrite_username, rewrite_password);
    defer alloc.free(rewrite_authorization);
    const rewrite_headers = [_]http.RequestHeader{.{ .name = "authorization", .value = rewrite_authorization }};
    const reader_authorization = try basicAuthorization(alloc, "pk-reader", "pk-reader-durable-password");
    defer alloc.free(reader_authorization);
    const reader_headers = [_]http.RequestHeader{.{ .name = "authorization", .value = reader_authorization }};
    var tmp = std.testing.tmpDir(.{});
    var succeeded = false;
    const preserve_failure = if (platform.env.getenv("ANTFLY_PRESERVE_SQL_OWNER_TEST_FAILURE")) |value| std.mem.eql(u8, value, "1") else false;
    defer if (succeeded or !preserve_failure) tmp.cleanup() else {
        tmp.dir.close(std.testing.io);
        tmp.parent_dir.close(std.testing.io);
    };
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    errdefer if (preserve_failure) std.debug.print("SQL owner fixture retained failed root={s}\n", .{root});
    const meta_root = try std.fmt.allocPrint(alloc, "{s}/metadata", .{root});
    defer alloc.free(meta_root);
    const data_root = try std.fmt.allocPrint(alloc, "{s}/data", .{root});
    defer alloc.free(data_root);
    const meta_catalog = try std.fmt.allocPrint(alloc, "{s}/metadata-catalog", .{root});
    defer alloc.free(meta_catalog);
    const data_catalog = try std.fmt.allocPrint(alloc, "{s}/data-catalog", .{root});
    defer alloc.free(data_catalog);
    const snapshots = try std.fmt.allocPrint(alloc, "{s}/snapshots", .{root});
    defer alloc.free(snapshots);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    // Session campaigns opt in to the same native durable registry used by
    // production, not a mock or the legacy filesystem DocStore fallback.
    const native_sessions = if (@hasDecl(Campaign, "native_sessions")) Campaign.native_sessions else false;
    const native_auth = if (@hasDecl(Campaign, "native_auth")) Campaign.native_auth else false;
    const public_anonymous = if (@hasDecl(Campaign, "public_anonymous")) Campaign.public_anonymous else false;
    if (public_anonymous and native_auth) @compileError("anonymous SQL campaign cannot also require public authentication");
    const cold_catalog = if (@hasDecl(Campaign, "cold_catalog")) Campaign.cold_catalog else false;
    const producer_plan_reads_forbidden = if (@hasDecl(Campaign, "producer_plan_reads_forbidden")) Campaign.producer_plan_reads_forbidden else false;
    const session_path = try std.fmt.allocPrint(alloc, "{s}/sql-sessions", .{root});
    defer alloc.free(session_path);
    const local = @import("antfly_local_sources");
    const native_restore_jobs = if (@hasDecl(Campaign, "native_restore_jobs")) Campaign.native_restore_jobs else false;
    var session_backend: ?local.storage_lsm_backend.BackendHandle = if (native_sessions or native_restore_jobs) try local.storage_lsm_backend.BackendHandle.open(alloc, session_path, .{}) else null;
    defer if (session_backend) |*backend| backend.close();
    var session_store: ?local.storage_backend_erased.Store = if (native_sessions) try session_backend.?.backend.runtimeStore(alloc, .{ .name = "system/api-transaction-sessions" }) else null;
    defer if (session_store) |*store| store.deinit();
    var restore_job_store: ?local.storage_backend_erased.Store = if (native_restore_jobs)
        try (if (session_backend) |*backend| backend else return error.RestoreJobPersistenceUnavailable).backend.runtimeStore(alloc, .{ .name = "system/api-restore-jobs" })
    else
        null;
    defer if (restore_job_store) |*store| store.deinit();
    var sessions = if (session_store) |*store| @import("../../transactions.zig").DurableSessionStore.initRuntime(alloc, store) else null;
    defer if (sessions) |*store| store.deinitVolatilePayloads();
    const shared_artifacts = if (@hasDecl(Campaign, "shared_artifacts")) Campaign.shared_artifacts else false;
    const artifact_path: ?[]u8 = if (shared_artifacts) try std.fmt.allocPrint(alloc, "{s}/shared-artifacts", .{root}) else null;
    defer if (artifact_path) |path| alloc.free(path);
    const FsStore = @import("../../../serverless/artifacts/fs_store.zig").FsStore;
    var artifact_owner: ?FsStore = if (artifact_path) |path| try FsStore.init(alloc, path) else null;
    defer if (artifact_owner) |*owner| owner.deinit();
    const artifact_store = if (artifact_owner) |*owner| store: {
        var store = owner.artifactStore();
        store.shared_across_owners = true;
        var identity: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(artifact_path.?, &identity, .{});
        store.namespace_identity = identity;
        break :store store;
    } else null;
    const metadata_auth = if (@hasDecl(Campaign, "metadata_auth_disabled")) !Campaign.metadata_auth_disabled else true;
    const metadata_cfg: metadata_runtime.ServerConfig = .{
        .local_node_id = 1,
        .metadata_group_id = 2188,
        .replica_root_dir = meta_root,
        .replica_catalog_path = meta_catalog,
        .snapshot_root_dir = snapshots,
        .observe_local_replica_root = true,
        .api_server_cfg = .{ .document_artifact_store = artifact_store, .node_config = if (@hasDecl(Campaign, "nodeConfig")) campaign.nodeConfig() else null, .auth_enabled = metadata_auth, .user_manager = if (metadata_auth) &auth_manager else null, .trusted_principal_secret = trusted_secret, .trusted_principal_issuer = issuer, .internal_service_secret = internal_secret, .internal_service_issuer = issuer, .internal_service_auth_capability = "v1; mode=enforce" },
    };
    var metadata = try metadata_runtime.Server.init(process_alloc, metadata_cfg);
    var metadata_live = true;
    defer if (metadata_live) metadata.deinit();
    holdScopeRetirement(Campaign, metadata.server.owned_public_http_server);
    try metadata.start();
    try metadata.bootstrapLocal(2188, 1);
    var meta_raft = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &metadata, .run_once = metadataRaft }, std.time.ns_per_ms);
    var meta_raft_live = true;
    defer if (meta_raft_live) meta_raft.deinit();
    try meta_raft.start();
    var meta_control = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &metadata, .run_once = metadataControl }, std.time.ns_per_ms);
    var meta_control_live = true;
    defer if (meta_control_live) meta_control.deinit();
    try meta_control.start();
    for (0..600) |_| {
        if (try metadata.server.svc.metadataIncarnation() != null) break;
        try io_impl.io().sleep(.fromMilliseconds(10), .awake);
    } else return error.MetadataIncarnationUnavailable;
    var metadata_uri = try metadata.adminBaseUri(alloc);
    defer alloc.free(metadata_uri);
    var data = try data_runtime.DataServer.initFromMetadataApiUrl(process_alloc, .{
        .replica_root_dir = data_root,
        .replica_catalog_path = data_catalog,
        .store_registration = .{ .node_id = 9, .store_id = 9, .role = "data" },
        .api_server_cfg = .{ .document_artifact_store = artifact_store, .node_config = if (@hasDecl(Campaign, "nodeConfig")) campaign.nodeConfig() else null, .deployment_mode = .distributed, .sql_preparation_secret = "fixture-private-sql-preparation-key-v1-32bytes", .sql_preparation_issuer = issuer, .auth_enabled = native_auth, .user_manager = if (native_auth) &auth_manager else null, .trusted_principal_secret = if (public_anonymous) null else trusted_secret, .trusted_principal_issuer = issuer, .setting_authority_secret = if (public_anonymous) trusted_secret else null, .setting_authority_issuer = if (public_anonymous) issuer else null, .internal_service_secret = internal_secret, .internal_service_issuer = issuer, .internal_service_auth_capability = "v1; mode=enforce", .session_store = if (sessions) |*store| store else null, .restore_job_store = if (restore_job_store) |*store| store else null },
    }, metadata_uri);
    var data_live = true;
    defer if (data_live) data.deinit();
    // Bind the producer capability before registration or data progress can
    // dispatch requests. The real data-owner authority source stays intact.
    var producer_source_vtable: ?http_server.StatusSource.VTable = null;
    if (@hasDecl(Campaign, "configureData")) try campaign.configureData(&data, io_impl.io());
    try data.start();
    holdScopeRetirement(Campaign, if (data.http_server) |*api| api else null);
    if (producer_plan_reads_forbidden)
        forbidProducerPlanReads(&data, &producer_source_vtable);
    for (0..32) |_| {
        data.registerNodeIfConfigured() catch |err| switch (err) {
            error.StoreRegistrationNotVisible => {
                try io_impl.io().sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
        break;
    } else return error.StoreRegistrationNotVisible;
    const data_tick = if (@hasDecl(Campaign, "three_voters")) raft.RuntimeCadence.default_raft_tick_ms * std.time.ns_per_ms else std.time.ns_per_ms;
    var data_raft = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &data, .run_once = dataRaft }, data_tick);
    var data_raft_live = true;
    defer if (data_raft_live) data_raft.deinit();
    try data_raft.start();
    var data_control = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &data, .run_once = dataControl }, std.time.ns_per_ms);
    var data_control_live = true;
    defer if (data_control_live) data_control.deinit();
    try data_control.start();
    const base = try data.baseUri(alloc);
    defer alloc.free(base);
    var executor = executor_mod.StdHttpExecutor.init(alloc, .{});
    defer executor.deinit();
    const transport = executor.executor();
    const now: i64 = @intCast(@divFloor(platform.time.realtimeNs(), std.time.ns_per_s));
    const claims = try std.fmt.allocPrint(alloc,
        \\{{"iss":"{s}","sub":"user:pk-rewrite-admin","tenant":"test","admin":true,"iat":{d},"exp":{d}}}
    , .{ issuer, now, now + 3600 });
    defer alloc.free(claims);
    const token = try test_helpers.encodeTrustedPrincipalToken(alloc, trusted_secret, claims);
    defer alloc.free(token);
    const headers = [_]http.RequestHeader{.{ .name = http_server.trusted_principal_header, .value = token }};
    var context: Context = .{
        .root = root,
        .alloc = alloc,
        .io = io_impl.io(),
        .metadata = &metadata,
        .data = &data,
        .transport = transport,
        .headers = &headers,
        .admin_headers = &rewrite_headers,
        .reader_headers = &reader_headers,
        .metadata_uri = metadata_uri,
        .base = base,
        .progress = .{ &meta_raft, &meta_control, &data_raft, &data_control },
    };
    try enrollOwnedTestRoot(&context, data_root);
    try campaign.beforeRestart(&context);
    try context.checkDrivers();
    // All borrowers drain before any durable owner closes. Ordinary data
    // campaigns keep metadata live; catalog campaigns reopen all three stores
    // independently. Authentication remains deliberately outside this fixture.
    // Keep ordered progress through logical scope retirement. Join those
    // external callers before the idempotent provider drain destroys API state.
    const shutdown_deadline = @import("../../../common/runtime_lifecycle.zig").ShutdownDeadline.afterMilliseconds(30_000);
    data.drainSqlConnectionsWithDeadline(shutdown_deadline);
    data_control.deinit();
    data_control_live = false;
    data_raft.deinit();
    data_raft_live = false;
    try data.quiesceExternalProviderUsersWithDeadline(shutdown_deadline);
    if (@hasDecl(Campaign, "require_clean_native_shutdown") and Campaign.require_clean_native_shutdown) {
        const source = http_server.StatusSource.fromMetadataHttpService(metadata.server.svc);
        const registration = data.store_registration orelse return error.StoreRegistrationRequired;
        const bytes = try source.systemCatalog(alloc, .{ .setting_admin = true }, .{ .sql_relation_boot_read = .{ .node = registration.node_id } });
        defer alloc.free(bytes);
        var observed = try std.json.parseFromSlice(@import("../../../metadata/sql/relation_lifecycle/boots.zig").Observation, alloc, bytes, .{});
        defer observed.deinit();
        const boot = observed.value.record orelse return error.SqlRelationOwnerUnavailable;
        try boot.validate();
        try std.testing.expect(observed.value.registration_current);
        try std.testing.expectEqual(@import("../../../metadata/sql/relation_lifecycle/boots.zig").Phase.clean, boot.phase);
    }
    data.deinit();
    data_live = false;
    if (cold_catalog) {
        meta_control.deinit();
        meta_control_live = false;
        meta_raft.deinit();
        meta_raft_live = false;
        metadata.deinit();
        metadata_live = false;
        // All API/metadata borrowers are gone. Retire process-local capsule
        // ownership before dropping/replacing this durable facade and backend.
        if (sessions) |*store| store.deinitVolatilePayloads();
        sessions = null;
        if (session_store) |*store| store.deinit();
        session_store = null;
        if (restore_job_store) |*store| store.deinit();
        restore_job_store = null;
        if (session_backend) |*backend| backend.close();
        session_backend = null;
        if (native_sessions or native_restore_jobs) {
            session_backend = try local.storage_lsm_backend.BackendHandle.open(alloc, session_path, .{});
        }
        if (native_restore_jobs) {
            restore_job_store = try session_backend.?.backend.runtimeStore(alloc, .{ .name = "system/api-restore-jobs" });
        }
        if (native_sessions) {
            session_store = try session_backend.?.backend.runtimeStore(alloc, .{ .name = "system/api-transaction-sessions" });
            sessions = @import("../../transactions.zig").DurableSessionStore.initRuntime(alloc, &session_store.?);
        }
        // A campaign may change deployment config only after all borrowers
        // have drained and before either HTTP server reopens the catalog.
        if (@hasDecl(Campaign, "afterCatalogDrain")) try campaign.afterCatalogDrain();
        metadata = try metadata_runtime.Server.init(process_alloc, metadata_cfg);
        metadata_live = true;
        holdScopeRetirement(Campaign, metadata.server.owned_public_http_server);
        try metadata.start();
        try metadata.bootstrapLocal(2188, 1);
        meta_raft = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &metadata, .run_once = metadataRaft }, std.time.ns_per_ms);
        meta_raft_live = true;
        try meta_raft.start();
        meta_control = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &metadata, .run_once = metadataControl }, std.time.ns_per_ms);
        meta_control_live = true;
        try meta_control.start();
        for (0..600) |_| {
            if (try metadata.server.svc.metadataIncarnation() != null) break;
            try io_impl.io().sleep(.fromMilliseconds(10), .awake);
        } else return error.MetadataIncarnationUnavailable;
        const next_uri = try metadata.adminBaseUri(alloc);
        alloc.free(metadata_uri);
        metadata_uri = next_uri;
        context.metadata_uri = metadata_uri;
    }
    data = try data_runtime.DataServer.initFromMetadataApiUrl(process_alloc, .{
        .replica_root_dir = data_root,
        .replica_catalog_path = data_catalog,
        .store_registration = .{ .node_id = 9, .store_id = 9, .role = "data" },
        .api_server_cfg = .{ .document_artifact_store = artifact_store, .node_config = if (@hasDecl(Campaign, "nodeConfig")) campaign.nodeConfig() else null, .deployment_mode = .distributed, .sql_preparation_secret = "fixture-private-sql-preparation-key-v1-32bytes", .sql_preparation_issuer = issuer, .auth_enabled = native_auth, .user_manager = if (native_auth) &auth_manager else null, .trusted_principal_secret = if (public_anonymous) null else trusted_secret, .trusted_principal_issuer = issuer, .setting_authority_secret = if (public_anonymous) trusted_secret else null, .setting_authority_issuer = if (public_anonymous) issuer else null, .internal_service_secret = internal_secret, .internal_service_issuer = issuer, .internal_service_auth_capability = "v1; mode=enforce", .session_store = if (sessions) |*store| store else null, .restore_job_store = if (restore_job_store) |*store| store else null },
    }, metadata_uri);
    data_live = true;
    if (@hasDecl(Campaign, "configureData")) try campaign.configureData(&data, io_impl.io());
    try data.start();
    holdScopeRetirement(Campaign, if (data.http_server) |*api| api else null);
    if (producer_plan_reads_forbidden)
        forbidProducerPlanReads(&data, &producer_source_vtable);
    for (0..32) |_| {
        data.registerNodeIfConfigured() catch |err| switch (err) {
            error.StoreRegistrationNotVisible => {
                try io_impl.io().sleep(.fromMilliseconds(1), .awake);
                continue;
            },
            else => return err,
        };
        break;
    } else return error.StoreRegistrationNotVisible;
    data_raft = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &data, .run_once = dataRaft }, data_tick);
    data_raft_live = true;
    try data_raft.start();
    data_control = raft.ManagedProgressDriver.init(io_impl.io(), .{ .ptr = &data, .run_once = dataControl }, std.time.ns_per_ms);
    data_control_live = true;
    try data_control.start();
    const restarted_base = try data.baseUri(alloc);
    defer alloc.free(restarted_base);
    context.base = restarted_base;
    try campaign.afterRestart(&context);
    try context.checkDrivers();
    succeeded = true;
}

/// Keep the transport pool intact when a campaign injects a metadata outcome.
pub fn MetadataForwarder(comptime Owner: type) type {
    return struct {
        inner: http.RequestExecutor,
        owner: *Owner,
        vtable: http.RequestExecutor.VTable,
        fn init(inner: http.RequestExecutor, owner: *Owner) @This() {
            return .{ .inner = inner, .owner = owner, .vtable = .{
                .execute = forward,
                .execute_stream = if (inner.vtable.execute_stream != null) stream else null,
                .supports_concurrent_requests = if (inner.vtable.supports_concurrent_requests != null) concurrent else null,
            } };
        }
        fn executor(self: *@This()) http.RequestExecutor {
            return .{ .ptr = self, .vtable = &self.vtable, .clock_io = self.inner.clock_io, .realtime_ns_fn = if (self.inner.realtime_ns_fn != null) realtime else null };
        }
        fn concurrent(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.inner.supportsConcurrentRequests();
        }
        fn realtime(ptr: *anyopaque) i128 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.inner.realtimeNs().?;
        }
        fn stream(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest, writer: http.StreamWriter) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return (try self.inner.executeStream(a, req, writer)) orelse error.TestUnexpectedResult;
        }
        fn forward(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.owner.intercept(self.inner, a, req);
        }
    };
}

pub fn installMetadataForwarders(data: *data_runtime.DataServer, owner: anytype) !void {
    const remote = data.remote_metadata orelse return error.TestUnexpectedResult;
    // Install before ingress/background progress. Preserve the original
    // executor and its opaque pointer for every forwarded request. Remote
    // owns the allocated slice; this campaign owns the proxy through close.
    try std.testing.expectEqual(@as(usize, 0), remote.request_executors.len);
    try std.testing.expectEqual(@as(usize, owner.forwarders.len), remote.http_executors.len);
    const executors = try remote.alloc.alloc(http.RequestExecutor, remote.http_executors.len);
    for (remote.http_executors, executors, 0..) |*inner, *out, i| {
        owner.forwarders[i] = MetadataForwarder(@TypeOf(owner.*)).init(inner.executor(), owner);
        out.* = owner.forwarders[i].executor();
    }
    remote.request_executors = executors;
}
