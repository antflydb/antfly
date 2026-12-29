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
const ant_json = @import("antfly-json");
const abi = @import("kernel_abi.zig");
const server_mod = @import("http_server.zig");
const handler_mod = @import("httpx_handler.zig");
const distributed_txn_contract = @import("antfly_local_sources").api_distributed_txn_contract;
const table_reads = @import("antfly_local_sources").api_table_read_source;
const table_writes = @import("antfly_local_sources").api_table_write_source;
const restore_jobs = @import("restore_jobs.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const hot_standby_http_operation = @import("../storage/hot_standby/http_operation.zig");
const httpx = @import("httpx");
const platform_sync = @import("antfly_platform").sync;
const runtime_http_bridge = @import("antfly_runtime_abi").http_bridge;
const metadata_api = @import("../metadata/api.zig");
const metadata_openapi = @import("antfly_metadata_openapi");
const usermgr_openapi = @import("antfly_usermgr_openapi");
const metadata_server_openapi = @import("antfly_metadata_server_openapi");
const usermgr_server_openapi = @import("antfly_usermgr_server_openapi");
const runtime_io_abi = @import("antfly_runtime_abi").io_abi;

pub const CreateContext = abi.CreateContext;
pub const CallContext = abi.CallContext;
pub const HandlerCreateContext = abi.HandlerCreateContext;

const ServerState = struct {
    owner_alloc: std.mem.Allocator,
    server: server_mod.ApiHttpServer,
    request_alloc_abi: abi.memory_abi.Allocator,
    runtime_io: RuntimeIoReceivers = .{},
    session_io: ?runtime_io_abi.Receiver = null,
};

const RuntimeIoReceivers = struct {
    api: ?runtime_io_abi.Receiver = null,
    api_network: ?runtime_io_abi.Receiver = null,
    api_filesystem: ?runtime_io_abi.Receiver = null,
    durable: ?runtime_io_abi.Receiver = null,
    request_forward: ?abi.RequestForwardLaneSource = null,

    fn init(self: *@This(), borrows: *const abi.RuntimeIoBorrows) !void {
        if (!abi.validContext(abi.RuntimeIoBorrows, borrows.version, borrows.struct_size))
            return error.UnsupportedVersion;
        self.request_forward = if (borrows.request_forward) |source| source.* else null;
        inline for (.{ "api", "api_network", "api_filesystem", "durable" }) |field| {
            @field(self, field) = if (@field(borrows, field)) |borrow| try borrow.receive() else null;
        }
    }

    fn views(self: *@This()) server_mod.RuntimeIoViews {
        var result: server_mod.RuntimeIoViews = .{ .request_forward = self.request_forward };
        inline for (.{ "api", "api_network", "api_filesystem", "durable" }) |field| {
            @field(result, field) = if (@field(self, field)) |*receiver| receiver.io() else null;
        }
        return result;
    }
};

const HandlerState = struct {
    alloc: std.mem.Allocator,
    handler: handler_mod.AntflyApiHandler,
    routes: std.ArrayListUnmanaged(*RouteState) = .empty,
    route_manifest: std.ArrayListUnmanaged(abi.RouteManifestEntry) = .empty,
    route_validator: httpx.Router,
    route_manifest_mutex: std.atomic.Mutex = .unlocked,
    route_manifest_ready: bool = false,
};

const RouteState = struct {
    owner: *HandlerState,
    handler: httpx.Handler,
};

const HttpResponseState = struct {
    alloc: std.mem.Allocator,
    response: httpx.Response,
    header_views: []abi.HeaderView,
};

fn fail(err: anyerror) abi.Status {
    // Error integers are archive-local. Preserve the originating name before
    // an undeclared error becomes a generic boundary failure; never log inputs.
    if (!@import("antfly_runtime_abi").error_abi.errorHasStableDetail(err))
        std.log.warn("API owner returned undeclared error err={s}", .{@errorName(err)});
    return abi.statusFromError(err);
}

fn validateVersion(version: u32) ?abi.Status {
    if (version == abi.abi_version) return null;
    return fail(error.UnsupportedVersion);
}

fn validateContext(comptime T: type, version: u32, struct_size: u32) ?abi.Status {
    if (!abi.validContext(T, version, struct_size)) return fail(error.UnsupportedVersion);
    return null;
}

fn validateNativeValue(
    comptime T: type,
    pointer: ?*const anyopaque,
    contract: abi.native_abi.TypeContract,
) ?abi.Status {
    if (T == void) {
        if (pointer != null or !contract.matches(.of(void)))
            return fail(error.InvalidArgument);
        return null;
    }
    if (pointer == null or !contract.matches(.of(T)))
        return fail(error.InvalidArgument);
    return null;
}

fn validateNativeOutput(
    comptime T: type,
    pointer: ?*anyopaque,
    contract: abi.native_abi.TypeContract,
) ?abi.Status {
    return validateNativeValue(T, pointer, contract);
}

fn validateCall(comptime Input: type, comptime Output: type, context: *const CallContext) ?abi.Status {
    if (validateContext(CallContext, context.abi_version, context.struct_size)) |failure| return failure;
    if (validateNativeValue(Input, context.input, context.input_contract)) |failure| return failure;
    if (validateNativeOutput(Output, context.output, context.output_contract)) |failure| return failure;
    return null;
}

fn serverState(context: *const CallContext) *ServerState {
    return @ptrCast(@alignCast(context.handle));
}

fn input(comptime T: type, context: *const CallContext) *const T {
    return @ptrCast(@alignCast(context.input orelse @panic("missing API kernel input")));
}

fn output(comptime T: type, context: *const CallContext) *T {
    return @ptrCast(@alignCast(context.output orelse @panic("missing API kernel output")));
}

pub fn create(context: *const CreateContext) callconv(.c) abi.Status {
    if (validateContext(CreateContext, context.abi_version, context.struct_size)) |failure| return failure;
    if (context.flags & ~CreateContext.fallible_init != 0)
        return fail(error.UnsupportedVersion);
    if (!context.owner_alloc.valid())
        return fail(error.UnsupportedVersion);
    if (!context.cfg_contract.matches(.of(server_mod.ApiHttpServerConfig)) or
        !context.source_contract.matches(.of(server_mod.StatusSource)) or
        !context.table_reads_contract.matches(.of(?table_reads.TableReadSource)) or
        !context.table_writes_contract.matches(.of(?table_writes.TableWriteSource)))
        return fail(error.InvalidArgument);
    const cfg: *const server_mod.ApiHttpServerConfig = @ptrCast(@alignCast(context.cfg));
    if (cfg.backend_runtime != null and context.runtime_io == null)
        return fail(error.InvalidArgument);
    if ((cfg.session_directory_key != null) != (context.session_io != null))
        return fail(error.InvalidArgument);
    const source: *const server_mod.StatusSource = @ptrCast(@alignCast(context.source));
    const reads: *const ?table_reads.TableReadSource = @ptrCast(@alignCast(context.table_reads));
    const writes: *const ?table_writes.TableWriteSource = @ptrCast(@alignCast(context.table_writes));
    const owner_alloc = context.owner_alloc.asStd();
    const state = owner_alloc.create(ServerState) catch |err| {
        std.log.err("API kernel create failed allocating state: error.{s}", .{@errorName(err)});
        return fail(err);
    };
    var published = false;
    defer if (!published) owner_alloc.destroy(state);

    state.owner_alloc = owner_alloc;
    state.runtime_io = .{};
    var imported_cfg = cfg.*;
    // std.Io errors are numbered separately in the host and the API archive.
    // Keep the executor supplied by the mount and translate every result,
    // including FileNotFound during lazy workflow admission.
    state.session_io = if (context.session_io) |borrow| borrow.receive() catch |err| return fail(err) else null;
    if (state.session_io) |*receiver| imported_cfg.session_directory_key.?.io = receiver.io();
    imported_cfg.imported_runtime_io = null;
    if (context.runtime_io) |borrows| {
        state.runtime_io.init(borrows) catch |err| return fail(err);
        imported_cfg.imported_runtime_io = state.runtime_io.views();
    }
    if (context.flags & CreateContext.fallible_init != 0) {
        state.server.initWithConfigInto(owner_alloc, imported_cfg, source.*, reads.*, writes.*) catch |err| {
            std.log.err("API kernel create failed initializing server: error.{s}", .{@errorName(err)});
            return fail(err);
        };
    } else {
        state.server = server_mod.ApiHttpServer.initWithProcessRequestAllocator(owner_alloc, imported_cfg, source.*, reads.*, writes.*);
    }
    state.server.initializeDistributedSql() catch |err| {
        state.server.deinit();
        return fail(err);
    };
    state.server.startPgwire() catch |err| {
        std.log.err("API pgwire listener startup failed: error.{s}", .{@errorName(err)});
        state.server.deinit();
        return fail(err);
    };
    // State is now at its final address. Begin optional disk recovery before
    // admitting requests; never launch a worker against init's returned value.
    state.server.prepareLakeCache() catch |err| {
        std.log.warn("lake cache startup deferred: error.{s}", .{@errorName(err)});
    };
    if (reads.*) |read_source| read_source.bindIncomingGraphRoutes(@ptrCast(&state.server.incoming_graph_routes));
    state.request_alloc_abi = .fromStd(&state.server.alloc);
    context.out_handle.* = state;
    context.out_request_alloc.* = &state.request_alloc_abi;
    published = true;
    return .ok;
}

pub fn destroy(opaque_handle: *anyopaque) callconv(.c) void {
    const state: *ServerState = @ptrCast(@alignCast(opaque_handle));
    const owner_alloc = state.owner_alloc;
    state.server.deinit();
    owner_alloc.destroy(state);
}

pub fn requestStats(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, server_mod.ApiHttpServer.RequestStats, context)) |failure| return failure;
    output(server_mod.ApiHttpServer.RequestStats, context).* = serverState(context).server.requestStats();
    return .ok;
}

pub fn pgwireStats(context: *const CallContext) callconv(.c) abi.Status {
    const Result = ?server_mod.ApiHttpServer.PgwireStats;
    if (validateCall(void, Result, context)) |failure| return failure;
    output(Result, context).* = serverState(context).server.pgwireStats();
    return .ok;
}

pub fn queryAdmissionStats(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, server_mod.RequestAdmission.Stats, context)) |failure| return failure;
    output(server_mod.RequestAdmission.Stats, context).* = serverState(context).server.queryAdmissionStats();
    return .ok;
}

pub fn writeAdmissionStats(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, server_mod.RequestAdmission.Stats, context)) |failure| return failure;
    output(server_mod.RequestAdmission.Stats, context).* = serverState(context).server.writeAdmissionStats();
    return .ok;
}

pub fn inferenceAdmissionStats(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, server_mod.RequestAdmission.Stats, context)) |failure| return failure;
    output(server_mod.RequestAdmission.Stats, context).* = serverState(context).server.inferenceAdmissionStats();
    return .ok;
}

pub fn setProvider(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(?managed_embedder.AntflyProvider, void, context)) |failure| return failure;
    serverState(context).server.antfly_provider = input(?managed_embedder.AntflyProvider, context).*;
    return .ok;
}

pub fn setHotStandbyExecutor(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(?hot_standby_http_operation.Executor, void, context)) |failure| return failure;
    serverState(context).server.setHotStandbyInternalExecutor(input(?hot_standby_http_operation.Executor, context).*);
    return .ok;
}

pub fn lakeStreamOwnerOptions(context: *const CallContext) callconv(.c) abi.Status {
    const owner = @import("lake_source_owner.zig");
    if (validateCall(owner.OptionsInput, owner.Options, context)) |failure| return failure;
    output(owner.Options, context).* = serverState(context).server.lakeStreamOwnerOptions(input(owner.OptionsInput, context).*) catch |err| return fail(err);
    return .ok;
}

pub fn attachRuntimeRestoreStore(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(backend_erased.Store, void, context)) |failure| return failure;
    serverState(context).server.attachRestoreJobRuntimeStore(@constCast(input(backend_erased.Store, context))) catch |err|
        return fail(err);
    return .ok;
}

pub fn attachReplicatedRestoreStore(
    abi_version: u32,
    server_handle: *anyopaque,
    persistence_opaque: *const anyopaque,
) callconv(.c) abi.Status {
    if (validateVersion(abi_version)) |failure| {
        std.log.warn("restore job attachment API ABI mismatch: caller={d} owner={d}", .{ abi_version, abi.abi_version });
        return failure;
    }
    const persistence: *const restore_jobs.ReplicatedPersistence = @ptrCast(@alignCast(persistence_opaque));
    if (!restore_jobs.ReplicatedPersistence.supportedVersion(persistence.version)) {
        std.log.warn("restore job persistence ABI mismatch: provider={d} supported={d}..{d}", .{ persistence.version, restore_jobs.ReplicatedPersistence.abi_version, restore_jobs.ReplicatedPersistence.work_authority_version });
        return fail(error.UnsupportedVersion);
    }
    const state: *ServerState = @ptrCast(@alignCast(server_handle));
    state.server.attachReplicatedRestoreJobStore(persistence.*) catch |err| {
        const status = fail(err);
        std.log.warn("restore job persistence load failed after ABI validation: version={d} code={d} detail={d}", .{ persistence.version, status.code, status.detail });
        return status;
    };
    return .ok;
}

pub fn authorizeSqlLock(context: *const CallContext) callconv(.c) abi.Status {
    const Input = @import("sql/session/data_locks.zig").AuthorizationInput;
    const Output = @import("antfly_local_sources").storage_pessimistic_lock_control.Command;
    if (validateCall(Input, Output, context)) |failure| return failure;
    output(Output, context).* = serverState(context).server.authorizeSqlLock(input(Input, context).*) catch |err| return fail(err);
    return .ok;
}

pub fn queryPopulationJob(context: *const CallContext) callconv(.c) abi.Status {
    const Input = @import("../metadata/query_population_job.zig").Input;
    if (validateCall(Input, []u8, context)) |failure| return failure;
    const value = input(Input, context).*;
    output([]u8, context).* = serverState(context).server.executeQueryPopulationJob(value.alloc, value.context, value.request) catch |err| return fail(err);
    return .ok;
}

pub fn drainSqlConnections(context: *const CallContext) callconv(.c) abi.Status {
    const Deadline = @import("../common/runtime_lifecycle.zig").ShutdownDeadline;
    if (validateCall(Deadline, void, context)) |failure| return failure;
    serverState(context).server.drainSqlConnections(input(Deadline, context).*) catch |err| return fail(err);
    return .ok;
}

pub fn resumeRestoreJobs(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, void, context)) |failure| return failure;
    serverState(context).server.resumeRestoreJobsOnce() catch |err| return fail(err);
    return .ok;
}

pub fn pollRestoreJobs(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, void, context)) |failure| return failure;
    serverState(context).server.pollRestoreJobsOnce() catch |err| return fail(err);
    return .ok;
}

pub fn prepareRestoreLeadership(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(u64, void, context)) |failure| return failure;
    serverState(context).server.prepareRestoreLeadership(input(u64, context).*) catch |err| return fail(err);
    return .ok;
}

fn attachAgentJobGroup(context: *const CallContext) callconv(.c) abi.Status {
    const Group = @import("../metadata/job_state.zig").FencedAgentGroup;
    if (validateCall(Group, void, context)) |failure| return failure;
    serverState(context).server.attachAgentJobGroup(input(Group, context).*) catch |err| return fail(err);
    return .ok;
}

pub fn generatedDagPublication(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(abi.GeneratedDagPublicationInput, bool, context)) |failure| return failure;
    const in = input(abi.GeneratedDagPublicationInput, context);
    output(bool, context).* = @import("sql/session/prepared_coordinator.zig").driveGeneratedGraphPublication(&serverState(context).server, in.*) catch |err| return fail(err);
    return .ok;
}

pub fn contextStatement(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(abi.ContextStatementInput, abi.ContextStatementOutput, context)) |failure| return failure;
    const in = input(abi.ContextStatementInput, context);
    output(abi.ContextStatementOutput, context).result = serverState(context).server.executeContextStatement(in.allocator, in.owner_table_id, in.source_table_id, in.source_table, in.limit, in.request) catch |err| return fail(err);
    return .ok;
}

pub fn runCatalogRecovery(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(abi.CatalogRecoveryInput, void, context)) |failure| return failure;
    serverState(context).server.runCatalogRecovery(input(abi.CatalogRecoveryInput, context).*) catch |err| return fail(err);
    return .ok;
}

pub fn scheduleSessionMaintenance(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, void, context)) |failure| return failure;
    serverState(context).server.scheduleSessionMaintenance() catch |err| return fail(err);
    return .ok;
}

pub fn storageMaintenanceActive(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, bool, context)) |failure| return failure;
    output(bool, context).* = serverState(context).server.storageMaintenanceExclusiveActive();
    return .ok;
}

pub fn checkReady(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, void, context)) |failure| return failure;
    serverState(context).server.checkReady() catch |err| return fail(err);
    return .ok;
}

pub fn authorizeInference(context: *const abi.AuthorizeInferenceContext) callconv(.c) abi.Status {
    if (validateContext(abi.AuthorizeInferenceContext, context.abi_version, context.struct_size)) |failure| return failure;
    const state: *ServerState = @ptrCast(@alignCast(context.handle));
    context.out_decision.* = state.server.authorizeInferenceRequest(.{
        .authorization = context.authorization.slice(),
        .trusted_principal = context.trusted_principal.slice(),
    }, context.permission) catch |err| return fail(err);
    return .ok;
}

pub fn handlerCreate(context: *const HandlerCreateContext) callconv(.c) abi.Status {
    if (validateContext(HandlerCreateContext, context.abi_version, context.struct_size)) |failure| return failure;
    const api_state: *ServerState = @ptrCast(@alignCast(context.api_server_handle));
    const state = api_state.owner_alloc.create(HandlerState) catch |err| return fail(err);
    state.* = .{
        .alloc = api_state.owner_alloc,
        .handler = .{ .api_server = &api_state.server },
        .route_validator = httpx.Router.init(api_state.owner_alloc),
    };
    context.out_handle.* = state;
    return .ok;
}

fn handlerState(context: *const CallContext) *HandlerState {
    return @ptrCast(@alignCast(context.handle));
}

pub fn handlerInit(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, void, context)) |failure| return failure;
    const state = handlerState(context);
    state.handler.initRuntime(state.alloc) catch |err|
        return fail(err);
    return .ok;
}

pub fn handlerStats(context: *const CallContext) callconv(.c) abi.Status {
    if (validateCall(void, abi.HandlerStats, context)) |failure| return failure;
    const handler = &handlerState(context).handler;
    const query = handler.api_server.queryAdmissionStats();
    const write = handler.api_server.writeAdmissionStats();
    const inference = handler.api_server.inferenceAdmissionStats();
    const query_body = handler.query_body_admission.stats();
    output(abi.HandlerStats, context).* = .{
        .query_capacity = query.capacity,
        .query_in_flight = query.in_flight,
        .query_peak_in_flight = query.peak_in_flight,
        .query_rejected_total = query.rejected_total,
        .write_capacity = write.capacity,
        .write_in_flight = write.in_flight,
        .write_peak_in_flight = write.peak_in_flight,
        .write_rejected_total = write.rejected_total,
        .inference_capacity = inference.capacity,
        .inference_in_flight = inference.in_flight,
        .inference_peak_in_flight = inference.peak_in_flight,
        .inference_rejected_total = inference.rejected_total,
        .query_body_capacity = query_body.capacity,
        .query_body_in_flight = query_body.in_flight,
        .query_body_peak_in_flight = query_body.peak_in_flight,
        .query_body_rejected_total = query_body.rejected_total,
    };
    return .ok;
}

pub fn handlerRouteManifest(context: *const abi.RouteManifestContext) callconv(.c) abi.Status {
    if (validateContext(abi.RouteManifestContext, context.abi_version, context.struct_size)) |failure| return failure;
    const state: *HandlerState = @ptrCast(@alignCast(context.handler_handle));
    platform_sync.lockYielding(&state.route_manifest_mutex);
    defer state.route_manifest_mutex.unlock();
    if (!state.route_manifest_ready) {
        const routes_start = state.routes.items.len;
        const manifest_start = state.route_manifest.items.len;
        const handler = &state.handler;
        var public_manifest = ManifestServer("/db/v1"){ .owner = state };
        var root_manifest = ManifestServer(""){ .owner = state };
        handler.registerRouteSets(&public_manifest, &root_manifest, true, true) catch |err| {
            for (state.routes.items[routes_start..]) |route| state.alloc.destroy(route);
            state.routes.shrinkRetainingCapacity(routes_start);
            state.route_manifest.shrinkRetainingCapacity(manifest_start);
            state.route_validator.deinit();
            state.route_validator = httpx.Router.init(state.alloc);
            return fail(err);
        };
        state.route_manifest_ready = true;
    }
    context.out_entries.* = if (state.route_manifest.items.len == 0) null else state.route_manifest.items.ptr;
    context.out_len.* = state.route_manifest.items.len;
    return .ok;
}

fn exportHttpResponse(
    alloc: std.mem.Allocator,
    response: httpx.Response,
    out_handle: *?*anyopaque,
    out_view: *abi.HttpResponseView,
) !void {
    const response_state = try alloc.create(HttpResponseState);
    errdefer alloc.destroy(response_state);
    const response_headers = response.headers.iterator();
    const header_views = try alloc.alloc(abi.HeaderView, response_headers.len);
    errdefer alloc.free(header_views);
    for (response_headers, 0..) |header, i| {
        header_views[i] = .{
            .name = abi.Bytes.init(header.name),
            .value = abi.Bytes.init(header.value),
        };
    }
    response_state.* = .{
        .alloc = alloc,
        .response = response,
        .header_views = header_views,
    };
    out_handle.* = response_state;
    out_view.* = .{
        .status = response.status.code,
        .content_type = abi.OptionalBytes.init(response.contentType()),
        .headers_ptr = if (header_views.len == 0) null else header_views.ptr,
        .headers_len = header_views.len,
        .body = abi.Bytes.init(response.body orelse ""),
    };
}

pub fn handlerAuthorizeInternalService(context: *const abi.InternalServiceAuthContext) callconv(.c) abi.Status {
    if (validateContext(abi.InternalServiceAuthContext, context.abi_version, context.struct_size)) |failure| return failure;
    var executor = context.executor.receive() catch |err| return fail(err);
    const io = executor.io();
    const state: *HandlerState = @ptrCast(@alignCast(context.handler_handle));
    const request = context.request;
    const alloc = state.alloc;
    context.out_response_handle.* = null;
    context.out_legacy_accepted.* = 0;

    const query = request.query.slice();
    const target = if (query) |value|
        std.fmt.allocPrint(alloc, "{s}?{s}", .{ request.path.slice(), value }) catch |err| return fail(err)
    else
        alloc.dupe(u8, request.path.slice()) catch |err| return fail(err);
    defer alloc.free(target);

    var http_request = httpx.Request.init(alloc, switch (request.method) {
        .get => .GET,
        .post => .POST,
        .put => .PUT,
        .delete => .DELETE,
        .patch => .PATCH,
    }, target) catch |err| return fail(err);
    defer http_request.deinit();
    const input_headers = if (request.headers_ptr) |ptr| ptr[0..request.headers_len] else &.{};
    for (input_headers) |header|
        http_request.headers.append(header.name.slice(), header.value.slice()) catch |err| return fail(err);

    var http_context = httpx.Context.init(alloc, io, &http_request);
    defer http_context.deinit();
    var legacy_accepted = false;
    if (state.handler.authorizeHostInternalServiceRoute(&http_context, &legacy_accepted) catch |err| return fail(err)) |response| {
        var owned_response = response;
        errdefer owned_response.deinit();
        exportHttpResponse(alloc, owned_response, context.out_response_handle, context.out_response) catch |err| return fail(err);
    } else if (legacy_accepted) {
        context.out_legacy_accepted.* = 1;
    }
    return .ok;
}

pub fn handlerHandleHttp(context: *const abi.HttpHandleContext) callconv(.c) abi.Status {
    if (validateContext(abi.HttpHandleContext, context.abi_version, context.struct_size)) |failure| return failure;
    var executor = context.executor.receive() catch |err| return fail(err);
    const io = executor.io();
    const route: *RouteState = @ptrCast(@alignCast(context.route_handle));
    const state = route.owner;
    const request = context.request;
    const alloc = state.alloc;
    const input_headers = if (request.headers_ptr) |ptr| ptr[0..request.headers_len] else &.{};

    const query = request.query.slice();
    const target = if (query) |value|
        std.fmt.allocPrint(alloc, "{s}?{s}", .{ request.path.slice(), value }) catch |err| return fail(err)
    else
        alloc.dupe(u8, request.path.slice()) catch |err| return fail(err);
    defer alloc.free(target);

    var http_request = httpx.Request.init(alloc, switch (request.method) {
        .get => .GET,
        .post => .POST,
        .put => .PUT,
        .delete => .DELETE,
        .patch => .PATCH,
    }, target) catch |err| return fail(err);
    defer http_request.deinit();
    for (input_headers) |header|
        http_request.headers.append(header.name.slice(), header.value.slice()) catch |err| return fail(err);
    http_request.body = request.body.slice();

    const input_params = if (request.params_ptr) |ptr| ptr[0..request.params_len] else &.{};
    const params = alloc.alloc(httpx.RouteParam, input_params.len) catch |err| return fail(err);
    defer alloc.free(params);
    for (input_params, 0..) |param, i| {
        params[i] = .{ .name = param.name.slice(), .value = param.value.slice() };
    }

    var http_context = httpx.Context.init(alloc, io, &http_request);
    defer http_context.deinit();
    http_context.params = params;
    runtime_http_bridge.installInbound(&http_context, &context.cancellation, &context.body_source, &context.stream);
    var response = state.handler.dispatchLinkedRoute(&http_context, route.handler) catch |err| return fail(err);
    errdefer response.deinit();

    exportHttpResponse(alloc, response, context.out_response_handle, context.out_response) catch |err| return fail(err);
    return .ok;
}

pub fn handlerDestroyHttpResponse(response_handle: *anyopaque) callconv(.c) void {
    const state: *HttpResponseState = @ptrCast(@alignCast(response_handle));
    const alloc = state.alloc;
    state.response.deinit();
    alloc.free(state.header_views);
    alloc.destroy(state);
}

pub fn handlerDestroy(opaque_handle: *anyopaque) callconv(.c) void {
    const state: *HandlerState = @ptrCast(@alignCast(opaque_handle));
    const alloc = state.alloc;
    for (state.routes.items) |route| alloc.destroy(route);
    state.routes.deinit(alloc);
    state.route_manifest.deinit(alloc);
    state.route_validator.deinit();
    state.handler.deinitRuntime();
    alloc.destroy(state);
}

const function_table: abi.FunctionTable = .{
    .abi_version = abi.abi_version,
    .struct_size = @sizeOf(abi.FunctionTable),
    .capabilities = abi.Capability.core |
        abi.Capability.route_manifest |
        abi.Capability.inference_admission_stats |
        abi.Capability.internal_service_ingress | abi.Capability.lake_stream_owner |
        abi.Capability.context_statement | abi.Capability.generated_dag_publication | abi.Capability.pgwire_stats | abi.Capability.agent_job_group,
    .create = &create,
    .destroy = &destroy,
    .request_stats = &requestStats,
    .pgwire_stats = &pgwireStats,
    .attach_agent_job_group = &attachAgentJobGroup,
    .query_admission_stats = &queryAdmissionStats,
    .write_admission_stats = &writeAdmissionStats,
    .set_provider = &setProvider,
    .set_ha_executor = &setHotStandbyExecutor,
    .attach_runtime_restore_store = &attachRuntimeRestoreStore,
    .attach_replicated_restore_store = &attachReplicatedRestoreStore,
    .query_population_job = &queryPopulationJob,
    .authorize_sql_lock = &authorizeSqlLock,
    .drain_sql_connections = &drainSqlConnections,
    .resume_restore_jobs = &resumeRestoreJobs,
    .poll_restore_jobs = &pollRestoreJobs,
    .prepare_restore_leadership = &prepareRestoreLeadership,
    .run_catalog_recovery = &runCatalogRecovery,
    .schedule_session_maintenance = &scheduleSessionMaintenance,
    .storage_maintenance_active = &storageMaintenanceActive,
    .check_ready = &checkReady,
    .authorize_inference = &authorizeInference,
    .handler_create = &handlerCreate,
    .handler_init = &handlerInit,
    .handler_stats = &handlerStats,
    .handler_route_manifest = &handlerRouteManifest,
    .handler_handle_http = &handlerHandleHttp,
    .handler_destroy_http_response = &handlerDestroyHttpResponse,
    .handler_destroy = &handlerDestroy,
    .inference_admission_stats = &inferenceAdmissionStats,
    .handler_authorize_internal_service = &handlerAuthorizeInternalService,
    .lake_stream_owner_options = &lakeStreamOwnerOptions,
    .context_statement = &contextStatement,
    .generated_dag_publication = &generatedDagPublication,
};

pub fn getFunctionTable() callconv(.c) *const abi.FunctionTable {
    return &function_table;
}

fn ManifestServer(comptime prefix: []const u8) type {
    return struct {
        owner: *HandlerState,

        fn register(self: *const @This(), method: abi.HttpMethod, comptime path: []const u8, handler: httpx.Handler) !void {
            try self.registerWithMetadata(method, path, handler, routeMetadata(method, path));
        }

        fn registerWithMetadata(self: *const @This(), method: abi.HttpMethod, comptime path: []const u8, handler: httpx.Handler, metadata: RouteMetadata) !void {
            self.owner.route_validator.add(switch (method) {
                .get => .GET,
                .post => .POST,
                .put => .PUT,
                .delete => .DELETE,
                .patch => .PATCH,
            }, prefix ++ path, handler) catch |err| {
                std.log.err("API kernel route manifest rejected method={s} path={s} err={}", .{
                    @tagName(method),
                    prefix ++ path,
                    err,
                });
                return err;
            };
            const route = try self.owner.alloc.create(RouteState);
            errdefer self.owner.alloc.destroy(route);
            route.* = .{
                .owner = self.owner,
                .handler = handler,
            };
            try self.owner.routes.append(self.owner.alloc, route);
            errdefer _ = self.owner.routes.pop();
            try self.owner.route_manifest.append(self.owner.alloc, .{
                .route_handle = route,
                .method = method,
                .path = abi.Bytes.init(prefix ++ path),
                .request_body = metadata.request_body,
                .streaming_response = @intFromBool(metadata.streaming_response),
            });
        }

        pub fn get(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.register(.get, path, handler);
        }

        pub fn post(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.register(.post, path, handler);
        }

        pub fn postStreamingRaw(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.registerWithMetadata(.post, path, handler, .{ .request_body = .streaming_raw, .streaming_response = true });
        }

        pub fn postResponseStreaming(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.registerWithMetadata(.post, path, handler, .{
                .request_body = .buffered,
                .streaming_response = true,
            });
        }

        pub fn put(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.register(.put, path, handler);
        }

        pub fn delete(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.register(.delete, path, handler);
        }

        pub fn patch(self: *const @This(), comptime path: []const u8, handler: httpx.Handler) !void {
            try self.register(.patch, path, handler);
        }
    };
}

const RouteMetadata = struct {
    request_body: abi.RequestBodyMode,
    streaming_response: bool,
};

fn routeMetadata(method: abi.HttpMethod, path: []const u8) RouteMetadata {
    if (std.mem.endsWith(u8, path, "/events") and std.mem.startsWith(u8, path, "/ai/v1/transcription/sessions/")) return .{ .request_body = .none, .streaming_response = true };
    const method_name = switch (method) {
        .get => "GET",
        .post => "POST",
        .put => "PUT",
        .delete => "DELETE",
        .patch => "PATCH",
    };
    inline for (.{ metadata_server_openapi.server.routes, usermgr_server_openapi.server.routes }) |routes| {
        for (routes) |route| {
            if (std.mem.eql(u8, route.method, method_name) and metadataPathMatches(route.path, path)) {
                return .{
                    .request_body = switch (route.request_body) {
                        .none => .none,
                        .buffered => .buffered,
                    },
                    .streaming_response = route.streaming_response,
                };
            }
        }
    }
    // Contextual routes predate generated metadata. Conservatively buffer
    // mutating methods; body-less operations remain correct and future manual
    // handlers cannot accidentally observe a partial H2 body.
    return .{
        .request_body = if (method == .get) .none else .buffered,
        .streaming_response = false,
    };
}

fn metadataPathMatches(metadata_path: []const u8, registered_path: []const u8) bool {
    var metadata_index: usize = 0;
    var registered_index: usize = 0;
    while (metadata_index < metadata_path.len and registered_index < registered_path.len) {
        if (metadata_path[metadata_index] == '{') {
            if (registered_path[registered_index] != ':') return false;
            const close = std.mem.indexOfScalarPos(u8, metadata_path, metadata_index + 1, '}') orelse return false;
            const name = metadata_path[metadata_index + 1 .. close];
            if (!std.mem.startsWith(u8, registered_path[registered_index + 1 ..], name)) return false;
            metadata_index = close + 1;
            registered_index += name.len + 1;
            continue;
        }
        if (metadata_path[metadata_index] != registered_path[registered_index]) return false;
        metadata_index += 1;
        registered_index += 1;
    }
    return metadata_index == metadata_path.len and registered_index == registered_path.len;
}

const KernelIngressTestStatus = struct {
    fn source(self: *@This()) server_mod.StatusSource {
        return .{ .ptr = self, .vtable = &.{ .status = status } };
    }

    fn status(_: *anyopaque) !metadata_api.MetadataStatus {
        return .{
            .metadata_group_id = 1,
            .metrics = .{},
            .projected_stores = 1,
        };
    }
};

const KernelIngressTestRoutes = struct {
    var mutation_calls: usize = 0;

    fn mutation(ctx: *httpx.Context) !httpx.Response {
        mutation_calls += 1;
        return ctx.text("unexpected mutation execution");
    }

    fn metadataNotLeader(_: *httpx.Context) !httpx.Response {
        return error.NotLeader;
    }
};

fn responseHeader(response: abi.HttpResponseView, name: []const u8) ?[]const u8 {
    const headers = if (response.headers_ptr) |ptr| ptr[0..response.headers_len] else return null;
    for (headers) |header| {
        if (std.ascii.eqlIgnoreCase(header.name.slice(), name)) return header.value.slice();
    }
    return null;
}

test "linked API route manifest preserves internal scan response streaming" {
    const alloc = std.testing.allocator;
    var status_source = KernelIngressTestStatus{};
    const api_server = try alloc.create(server_mod.ApiHttpServer);
    defer alloc.destroy(api_server);
    api_server.* = server_mod.ApiHttpServer.init(alloc, .{}, status_source.source(), null, null);
    defer api_server.deinit();
    var state = HandlerState{
        .alloc = alloc,
        .handler = .{ .api_server = api_server },
        .route_validator = httpx.Router.init(alloc),
    };
    defer {
        for (state.routes.items) |route| alloc.destroy(route);
        state.routes.deinit(alloc);
        state.route_manifest.deinit(alloc);
        state.route_validator.deinit();
    }
    var entries: ?[*]const abi.RouteManifestEntry = null;
    var len: usize = 0;
    const status = handlerRouteManifest(&.{
        .abi_version = abi.abi_version,
        .handler_handle = &state,
        .out_entries = &entries,
        .out_len = &len,
    });
    try std.testing.expect(status.isOk());
    const routes = @import("http_routes.zig").Routes;
    const table_prefix = routes.internal_groups_prefix ++ ":group_id/tables/:table_name";
    var found_scan = false;
    var found_query = false;
    var found_native_backup = false;
    var found_managed_range = false;
    var public_queries: usize = 0;
    var gateway_routes: usize = 0;
    for (entries.?[0..len]) |entry| {
        if (entry.method != .post) continue;
        if (@import("inference_gateway.zig").ownsPath(entry.path.slice())) {
            try std.testing.expectEqual(if (std.mem.endsWith(u8, entry.path.slice(), "/stream")) abi.RequestBodyMode.streaming_raw else abi.RequestBodyMode.buffered, entry.request_body);
            try std.testing.expectEqual(@as(u8, 1), entry.streaming_response);
            gateway_routes += 1;
        }
        inline for (.{ "/db/v1/query", "/db/v1/tables/:tableName/query", "/db/v1/databases/:databaseName/namespaces/:namespaceName/tables/:tableName/query" }) |path| {
            if (std.mem.eql(u8, entry.path.slice(), path)) {
                try std.testing.expectEqual(abi.RequestBodyMode.buffered, entry.request_body);
                try std.testing.expectEqual(@as(u8, 1), entry.streaming_response);
                public_queries += 1;
            }
        }
        if (std.mem.eql(u8, entry.path.slice(), table_prefix ++ routes.documents_suffix)) {
            try std.testing.expectEqual(abi.RequestBodyMode.buffered, entry.request_body);
            try std.testing.expectEqual(@as(u8, 1), entry.streaming_response);
            found_scan = true;
        }
        if (std.mem.eql(u8, entry.path.slice(), table_prefix ++ routes.query_suffix)) {
            try std.testing.expectEqual(abi.RequestBodyMode.buffered, entry.request_body);
            try std.testing.expectEqual(@as(u8, 0), entry.streaming_response);
            found_query = true;
        }
        if (std.mem.eql(u8, entry.path.slice(), @import("../internal/routes.zig").native_primary_backup)) {
            try std.testing.expectEqual(abi.RequestBodyMode.buffered, entry.request_body);
            try std.testing.expectEqual(@as(u8, 1), entry.streaming_response);
            found_native_backup = true;
        }
        if (std.mem.eql(u8, entry.path.slice(), @import("../internal/routes.zig").managed_range_read)) {
            try std.testing.expectEqual(abi.RequestBodyMode.buffered, entry.request_body);
            try std.testing.expectEqual(@as(u8, 1), entry.streaming_response);
            found_managed_range = true;
        }
    }
    try std.testing.expect(found_scan and found_query and found_native_backup and found_managed_range);
    try std.testing.expectEqual(@as(usize, 24), gateway_routes);
    try std.testing.expectEqual(@as(usize, 3), public_queries);
}

test "linked API dispatch preserves kernel-owned ingress policy" {
    const alloc = std.testing.allocator;
    var status_source = KernelIngressTestStatus{};
    const api_server = try alloc.create(server_mod.ApiHttpServer);
    defer alloc.destroy(api_server);
    api_server.* = server_mod.ApiHttpServer.init(
        alloc,
        .{
            .hot_standby_failover_safe_mutations_only = true,
            .internal_service_secret = "kernel-ingress-test-internal-secret-v1",
            .internal_service_issuer = "kernel-ingress-test",
        },
        status_source.source(),
        null,
        null,
    );
    defer api_server.deinit();

    var state = HandlerState{
        .alloc = alloc,
        .handler = .{ .api_server = api_server },
        .route_validator = httpx.Router.init(alloc),
    };
    defer state.route_validator.deinit();
    const test_io = std.testing.io;

    const internal_request = abi.HttpRequestView{
        .method = .post,
        .path = abi.Bytes.init("/internal/v1/tables/docs"),
    };
    var internal_response_handle: ?*anyopaque = null;
    var internal_response: abi.HttpResponseView = undefined;
    var legacy_accepted: u8 = 0;
    const internal_status = handlerAuthorizeInternalService(&.{
        .abi_version = abi.abi_version,
        .handler_handle = &state,
        .request = &internal_request,
        .executor = .init(&test_io),
        .out_response_handle = &internal_response_handle,
        .out_response = &internal_response,
        .out_legacy_accepted = &legacy_accepted,
    });
    try std.testing.expect(internal_status.isOk());
    try std.testing.expectEqual(@as(u16, 401), internal_response.status);
    try std.testing.expectEqual(@as(u8, 0), legacy_accepted);
    handlerDestroyHttpResponse(internal_response_handle.?);

    api_server.cfg.internal_service_accept_legacy_unauthenticated = true;
    internal_response_handle = null;
    const migration_status = handlerAuthorizeInternalService(&.{
        .abi_version = abi.abi_version,
        .handler_handle = &state,
        .request = &internal_request,
        .executor = .init(&test_io),
        .out_response_handle = &internal_response_handle,
        .out_response = &internal_response,
        .out_legacy_accepted = &legacy_accepted,
    });
    try std.testing.expect(migration_status.isOk());
    try std.testing.expect(internal_response_handle == null);
    try std.testing.expectEqual(@as(u8, 1), legacy_accepted);
    api_server.cfg.internal_service_accept_legacy_unauthenticated = false;

    KernelIngressTestRoutes.mutation_calls = 0;
    var mutation_route = RouteState{
        .owner = &state,
        .handler = httpx.Handler.from(KernelIngressTestRoutes.mutation),
    };
    const mutation_request = abi.HttpRequestView{
        .method = .post,
        .path = abi.Bytes.init("/db/v1/tables/docs"),
        .body = abi.OptionalBytes.init("{}"),
    };
    var mutation_response_handle: ?*anyopaque = null;
    var mutation_response: abi.HttpResponseView = undefined;
    const mutation_status = handlerHandleHttp(&.{
        .abi_version = abi.abi_version,
        .route_handle = &mutation_route,
        .request = &mutation_request,
        .executor = .init(&test_io),
        .out_response_handle = &mutation_response_handle,
        .out_response = &mutation_response,
    });
    try std.testing.expect(mutation_status.isOk());
    defer handlerDestroyHttpResponse(mutation_response_handle.?);
    try std.testing.expectEqual(@as(u16, 503), mutation_response.status);
    try std.testing.expectEqual(@as(usize, 0), KernelIngressTestRoutes.mutation_calls);
    try std.testing.expect(std.mem.indexOf(u8, mutation_response.body.slice(), "ha_mutation_not_replicated") != null);

    // Linked dispatch starts the transaction deadline before policy work, but
    // malformed metadata must not let an unauthenticated caller distinguish
    // an internal route. Validation runs only after service authentication.
    api_server.cfg.hot_standby_failover_safe_mutations_only = false;
    const invalid_deadline_headers = [_]abi.HeaderView{.{
        .name = abi.Bytes.init(distributed_txn_contract.pre_decision_remaining_ms_header),
        .value = abi.Bytes.init("5001"),
    }};
    var invalid_deadline_route = RouteState{
        .owner = &state,
        .handler = httpx.Handler.from(KernelIngressTestRoutes.mutation),
    };
    const invalid_deadline_request = abi.HttpRequestView{
        .method = .post,
        .path = abi.Bytes.init("/internal/v1/groups/7/tables/docs/txn-begin"),
        .headers_ptr = invalid_deadline_headers[0..].ptr,
        .headers_len = invalid_deadline_headers.len,
        .body = abi.OptionalBytes.init("{}"),
    };
    var invalid_deadline_response_handle: ?*anyopaque = null;
    var invalid_deadline_response: abi.HttpResponseView = undefined;
    const unauthenticated_deadline_status = handlerHandleHttp(&.{
        .abi_version = abi.abi_version,
        .route_handle = &invalid_deadline_route,
        .request = &invalid_deadline_request,
        .executor = .init(&test_io),
        .out_response_handle = &invalid_deadline_response_handle,
        .out_response = &invalid_deadline_response,
    });
    try std.testing.expect(unauthenticated_deadline_status.isOk());
    try std.testing.expectEqual(@as(u16, 401), invalid_deadline_response.status);
    handlerDestroyHttpResponse(invalid_deadline_response_handle.?);

    api_server.cfg.internal_service_accept_legacy_unauthenticated = true;
    invalid_deadline_response_handle = null;
    const authenticated_deadline_status = handlerHandleHttp(&.{
        .abi_version = abi.abi_version,
        .route_handle = &invalid_deadline_route,
        .request = &invalid_deadline_request,
        .executor = .init(&test_io),
        .out_response_handle = &invalid_deadline_response_handle,
        .out_response = &invalid_deadline_response,
    });
    try std.testing.expect(authenticated_deadline_status.isOk());
    try std.testing.expectEqual(@as(u16, 400), invalid_deadline_response.status);
    try std.testing.expectEqual(@as(usize, 0), KernelIngressTestRoutes.mutation_calls);
    handlerDestroyHttpResponse(invalid_deadline_response_handle.?);
    api_server.cfg.internal_service_accept_legacy_unauthenticated = false;

    var retry_route = RouteState{
        .owner = &state,
        .handler = httpx.Handler.from(KernelIngressTestRoutes.metadataNotLeader),
    };
    const retry_request = abi.HttpRequestView{
        .method = .get,
        .path = abi.Bytes.init("/db/v1/tables/docs"),
        .body = abi.OptionalBytes.init(""),
    };
    var retry_response_handle: ?*anyopaque = null;
    var retry_response: abi.HttpResponseView = undefined;
    const retry_status = handlerHandleHttp(&.{
        .abi_version = abi.abi_version,
        .route_handle = &retry_route,
        .request = &retry_request,
        .executor = .init(&test_io),
        .out_response_handle = &retry_response_handle,
        .out_response = &retry_response,
    });
    try std.testing.expect(retry_status.isOk());
    defer handlerDestroyHttpResponse(retry_response_handle.?);
    try std.testing.expectEqual(@as(u16, 503), retry_response.status);
    try std.testing.expectEqualStrings("1", responseHeader(retry_response, "Retry-After").?);
    try std.testing.expectEqualStrings("true", responseHeader(retry_response, "X-Antfly-Metadata-Not-Leader").?);
    try ant_json.testing.expectEqualJsonText(
        std.testing.allocator,
        "{\"code\":\"metadata_leader_unavailable\",\"error\":\"metadata leader unavailable\",\"message\":\"metadata leader unavailable\",\"retryable\":true,\"retry_after_ms\":1000}",
        retry_response.body.slice(),
    );
    try std.testing.expectEqual(@as(u64, 6), api_server.requestStats().request_count);
}

test "API kernel create rejects raw owner runtime without transferred capabilities" {
    const background = @import("antfly_local_sources").storage_background_runtime;
    var runtime = try background.BackendRuntimeHandle.init(std.testing.allocator, .{
        .backend = .manual,
        .borrowed_io = .{ .general = std.testing.io },
    });
    defer runtime.deinit();
    const cfg: server_mod.ApiHttpServerConfig = .{ .backend_runtime = runtime.ptr() };
    var token: u8 = 0;
    const Stub = struct {
        fn status(_: *anyopaque) anyerror!metadata_api.MetadataStatus {
            return error.UnsupportedOperation;
        }
    };
    const source: server_mod.StatusSource = .{ .ptr = &token, .vtable = &.{ .status = Stub.status } };
    const reads: ?table_reads.TableReadSource = null;
    const writes: ?table_writes.TableWriteSource = null;
    var allocator = std.testing.allocator;
    const owner_alloc = abi.memory_abi.Allocator.fromStd(&allocator);
    var handle: ?*anyopaque = null;
    var request_alloc: ?*const abi.memory_abi.Allocator = null;
    var context: CreateContext = .{
        .abi_version = abi.abi_version,
        .owner_alloc = &owner_alloc,
        .cfg = &cfg,
        .cfg_contract = .of(server_mod.ApiHttpServerConfig),
        .source = &source,
        .source_contract = .of(server_mod.StatusSource),
        .table_reads = &reads,
        .table_reads_contract = .of(?table_reads.TableReadSource),
        .table_writes = &writes,
        .table_writes_contract = .of(?table_writes.TableWriteSource),
        .out_handle = &handle,
        .out_request_alloc = &request_alloc,
    };
    const result = create(&context);
    defer if (handle) |created| destroy(created);
    std.debug.print("API_RUNTIME_IO_RAW_REJECT expects InvalidArgument\n", .{});
    try std.testing.expect(!result.isOk());
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(result));
    try std.testing.expect(handle == null);
    try std.testing.expect(request_alloc == null);
}

test "API kernel failed fallible create releases unpublished state" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(std.testing.io, "not-a-directory", .{});
    file.close(std.testing.io);
    const path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/not-a-directory/store", .{tmp.sub_path});
    defer std.testing.allocator.free(path);
    // Listener startup can fail after server initialization too. Both paths
    // must release the unpublished API owner and leave outputs untouched.
    for ([_]server_mod.ApiHttpServerConfig{
        .{ .session_store_path = path },
        .{ .pgwire = .{ .enabled = true } },
    }) |cfg| {
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        var accounting = std.testing.FailingAllocator.init(arena.allocator(), .{});
        var allocator = accounting.allocator();
        const owner_alloc = abi.memory_abi.Allocator.fromStd(&allocator);
        var token: u8 = 0;
        const Stub = struct {
            fn status(_: *anyopaque) anyerror!metadata_api.MetadataStatus {
                return error.UnsupportedOperation;
            }
        };
        const source: server_mod.StatusSource = .{ .ptr = &token, .vtable = &.{ .status = Stub.status } };
        const reads: ?table_reads.TableReadSource = null;
        const writes: ?table_writes.TableWriteSource = null;
        var handle: ?*anyopaque = null;
        var request_alloc: ?*const abi.memory_abi.Allocator = null;
        @import("antfly_test_error_logs").expectErrorLogs(1);
        const result = create(&.{
            .abi_version = abi.abi_version,
            .owner_alloc = &owner_alloc,
            .cfg = &cfg,
            .cfg_contract = .of(server_mod.ApiHttpServerConfig),
            .source = &source,
            .source_contract = .of(server_mod.StatusSource),
            .table_reads = &reads,
            .table_reads_contract = .of(?table_reads.TableReadSource),
            .table_writes = &writes,
            .table_writes_contract = .of(?table_writes.TableWriteSource),
            .flags = CreateContext.fallible_init,
            .out_handle = &handle,
            .out_request_alloc = &request_alloc,
        });
        defer if (handle) |created| destroy(created);
        try std.testing.expect(!result.isOk());
        try std.testing.expect(handle == null);
        try std.testing.expect(request_alloc == null);
        try std.testing.expect(accounting.allocated_bytes > 0);
        std.debug.print("API_CREATE_CLEANUP expects all owner bytes freed\n", .{});
        try std.testing.expectEqual(accounting.allocated_bytes, accounting.freed_bytes);
    }
}

test "API kernel runtime I/O receivers validate capability layout and domains" {
    var receivers: RuntimeIoReceivers = .{};
    var borrow = abi.native_abi.IoBorrow.init(&std.testing.io);
    const Grant = struct {
        fn withLane(raw: *anyopaque, context: *anyopaque, callback: abi.RequestForwardLaneSource.Callback) callconv(.c) bool {
            const lane: *const abi.native_abi.IoBorrow = @ptrCast(@alignCast(raw));
            callback(context, lane);
            return true;
        }

        fn inspect(raw: *anyopaque, lane: *const abi.native_abi.IoBorrow) callconv(.c) void {
            const received: *bool = @ptrCast(@alignCast(raw));
            var receiver = lane.receive() catch return;
            const io = receiver.io();
            received.* = io.userdata == std.testing.io.userdata and io.vtable == std.testing.io.vtable;
        }
    };
    var source: abi.RequestForwardLaneSource = .{ .context = &borrow, .with_lane = Grant.withLane };
    var borrows: abi.RuntimeIoBorrows = .{
        .api = &borrow,
        .api_network = &borrow,
        .api_filesystem = &borrow,
        .durable = &borrow,
        .request_forward = &source,
    };
    try receivers.init(&borrows);
    source = undefined; // The receiver owns a copy of the capability.
    const views = receivers.views();
    const grant = views.request_forward.?;
    var received = false;
    try std.testing.expect(grant.with_lane(grant.context, &received, Grant.inspect));
    try std.testing.expect(received);
    inline for (.{ "api", "api_network", "api_filesystem", "durable" }) |field| {
        const io = @field(views, field).?;
        try std.testing.expect(io.userdata == std.testing.io.userdata);
        try std.testing.expect(io.vtable == std.testing.io.vtable);
    }
    borrows.request_forward = null;
    borrows.version -= 1;
    try std.testing.expectError(error.UnsupportedVersion, receivers.init(&borrows));
    borrows.version = abi.abi_version;
    borrows.struct_size -= 1;
    try std.testing.expectError(error.UnsupportedVersion, receivers.init(&borrows));
    borrows.struct_size = @sizeOf(abi.RuntimeIoBorrows);
    borrow.contract.version +%= 1;
    try std.testing.expectError(error.InvalidArgument, receivers.init(&borrows));
}

test "API kernel runtime I/O receiver keeps imported unavailable views null" {
    var receivers: RuntimeIoReceivers = .{};
    try receivers.init(&.{});
    const views = receivers.views();
    inline for (.{ "api", "api_network", "api_filesystem", "durable" }) |field| {
        try std.testing.expect(@field(views, field) == null);
    }
}

test "API kernel create enforces owner I/O capabilities and preserves their lifetime" {
    const background = @import("antfly_local_sources").storage_background_runtime;
    var runtime = try background.BackendRuntimeHandle.init(std.testing.allocator, .{
        .backend = .manual,
        .borrowed_io = .{ .general = std.testing.io },
    });
    defer runtime.deinit();
    var cfg: server_mod.ApiHttpServerConfig = .{ .backend_runtime = runtime.ptr() };
    var token: u8 = 0;
    const Stub = struct {
        fn status(_: *anyopaque) anyerror!metadata_api.MetadataStatus {
            return error.UnsupportedOperation;
        }
    };
    const source: server_mod.StatusSource = .{ .ptr = &token, .vtable = &.{ .status = Stub.status } };
    const reads: ?table_reads.TableReadSource = null;
    const writes: ?table_writes.TableWriteSource = null;
    var allocator = std.testing.allocator;
    const owner_alloc = abi.memory_abi.Allocator.fromStd(&allocator);
    var handle: ?*anyopaque = null;
    var request_alloc: ?*const abi.memory_abi.Allocator = null;
    var context: CreateContext = .{
        .abi_version = abi.abi_version,
        .owner_alloc = &owner_alloc,
        .cfg = &cfg,
        .cfg_contract = .of(server_mod.ApiHttpServerConfig),
        .source = &source,
        .source_contract = .of(server_mod.StatusSource),
        .table_reads = &reads,
        .table_reads_contract = .of(?table_reads.TableReadSource),
        .table_writes = &writes,
        .table_writes_contract = .of(?table_writes.TableWriteSource),
        .out_handle = &handle,
        .out_request_alloc = &request_alloc,
    };
    const result = create(&context);
    defer if (handle) |created| destroy(created);
    try std.testing.expect(!result.isOk());
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(result));
    try std.testing.expect(handle == null);
    try std.testing.expect(request_alloc == null);
    var borrow = abi.native_abi.IoBorrow.init(&std.testing.io);
    const borrows: abi.RuntimeIoBorrows = .{
        .api = &borrow,
        .api_network = &borrow,
        .api_filesystem = &borrow,
        .durable = &borrow,
    };
    context.runtime_io = &borrows;
    borrow.contract.version +%= 1;
    const malformed = create(&context);
    try std.testing.expect(!malformed.isOk());
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(malformed));
    try std.testing.expect(handle == null);
    borrow = abi.native_abi.IoBorrow.init(&std.testing.io);
    const Dispatch = @FieldType(abi.native_abi.IoBorrow, "dispatch");
    const Parameters = @typeInfo(@typeInfo(Dispatch).pointer.child).@"fn".param_types;
    const Forward = struct {
        var owner_dispatch: Dispatch = undefined;

        fn dispatch(
            owner: Parameters[0].?,
            operation: Parameters[1].?,
            arguments: Parameters[2].?,
            out_value: Parameters[3].?,
            reader: Parameters[4].?,
            error_names: Parameters[5].?,
        ) callconv(.c) void {
            owner_dispatch(owner, operation, arguments, out_value, reader, error_names);
        }
    };
    Forward.owner_dispatch = borrow.dispatch;
    borrow.dispatch = &Forward.dispatch;
    const Probe = struct {
        fn run(io: std.Io) !void {
            try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, "/antfly-api-owner-borrow-missing", .{}));
        }
    };
    for ([_]u32{ 0, CreateContext.fallible_init }) |flags| {
        context.flags = flags;
        try std.testing.expect(create(&context).isOk());
        const state: *ServerState = @ptrCast(@alignCast(handle.?));
        try std.testing.expect(state.server.cfg.imported_runtime_io != null);
        const views = state.server.cfg.imported_runtime_io.?;
        inline for (.{ "api", "api_network", "api_filesystem", "durable" }) |field| {
            const view = @field(views, field).?;
            try std.testing.expect(view.userdata == @as(?*anyopaque, &@field(state.runtime_io, field).?));
            try std.testing.expect(view.vtable != std.testing.io.vtable);
        }
        const imported = state.server.sharedApiFilesystemIo().?;
        var future = try state.server.sharedApiIo().?.concurrent(Probe.run, .{imported});
        try future.await(state.server.sharedApiIo().?);
        destroy(handle.?);
        handle = null;
        try Probe.run(std.testing.io);
    }
    // An encrypted mount can have its own executor with no backend runtime.
    // Use the forwarding dispatch above to force a foreign receiver.
    var ring = @import("antfly_local_sources").common_secret_keyring.Keyring{
        .alloc = std.testing.allocator,
        .io = std.testing.io,
        .path = "unused",
    };
    context.runtime_io = null;
    cfg = .{ .session_directory_key = .{ .io = std.testing.io, .provider = ring.provider(), .owner = "sessions/17" } };
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(create(&context)));
    try std.testing.expect(handle == null);
    context.session_io = &borrow;
    borrow.contract.version +%= 1;
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(create(&context)));
    try std.testing.expect(handle == null);
    borrow.contract.version -%= 1;
    try std.testing.expect(create(&context).isOk());
    const state: *ServerState = @ptrCast(@alignCast(handle.?));
    const key = state.server.cfg.session_directory_key.?;
    try std.testing.expect(key.io.userdata == @as(?*anyopaque, &state.session_io.?));
    try std.testing.expect(key.io.vtable != std.testing.io.vtable);
    try Probe.run(key.io);
    destroy(handle.?);
    handle = null;
    cfg.session_directory_key = null;
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(create(&context)));
    try std.testing.expect(handle == null);
}

test "API kernel context statement rejects a member-only result contract before reading borrowed inputs" {
    const MemberOnly = struct { result: []const abi.ContextStatementMember };
    var legacy: MemberOnly = .{ .result = &.{} };
    var call: CallContext = .{
        .abi_version = 62,
        .handle = @ptrFromInt(1),
        .input = @ptrFromInt(1),
        .input_contract = .of(abi.ContextStatementInput),
        .output = &legacy,
        .output_contract = .of(MemberOnly),
    };
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(function_table.context_statement(&call)));
    call.abi_version = abi.abi_version;
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(function_table.context_statement(&call)));
}

test "API kernel combined privacy profile rejects34 and mismatched types before borrowed inputs" {
    var allocator = std.testing.allocator;
    const owner_alloc = abi.memory_abi.Allocator.fromStd(&allocator);
    var handle: ?*anyopaque = null;
    var request_alloc: ?*const abi.memory_abi.Allocator = null;
    var context: CreateContext = .{
        .abi_version = 35,
        .owner_alloc = &owner_alloc,
        // A rejected profile/contract must never dereference these inputs.
        .cfg = @ptrFromInt(1),
        .cfg_contract = .of(server_mod.ApiHttpServerConfig),
        .source = @ptrFromInt(1),
        .source_contract = .of(server_mod.StatusSource),
        .table_reads = @ptrFromInt(1),
        .table_reads_contract = .of(?table_reads.TableReadSource),
        .table_writes = @ptrFromInt(1),
        .table_writes_contract = .of(?table_writes.TableWriteSource),
        .out_handle = &handle,
        .out_request_alloc = &request_alloc,
    };
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = 55;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = 34;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = 33;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = 32;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = 31;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&context)));
    context.abi_version = abi.abi_version;
    inline for (.{ "cfg_contract", "source_contract", "table_reads_contract", "table_writes_contract" }) |field| {
        const retained = @field(context, field);
        @field(context, field).layout_id ^= 1;
        try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(create(&context)));
        try std.testing.expect(handle == null and request_alloc == null);
        @field(context, field) = retained;
    }
}

test "API kernel SQL shutdown validates deadline authority before handle access and forwards the exact lifecycle" {
    const old: CreateContext = .{
        .abi_version = 33,
        .owner_alloc = @ptrFromInt(0x1000),
        .cfg = @ptrFromInt(0x1000),
        .cfg_contract = .of(void),
        .source = @ptrFromInt(0x1000),
        .source_contract = .of(void),
        .table_reads = @ptrFromInt(0x1000),
        .table_reads_contract = .of(void),
        .table_writes = @ptrFromInt(0x1000),
        .table_writes_contract = .of(void),
        .out_handle = @ptrFromInt(0x1000),
        .out_request_alloc = @ptrFromInt(0x1000),
    };
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(create(&old)));

    const Deadline = @import("../common/runtime_lifecycle.zig").ShutdownDeadline;
    var deadline = Deadline.afterMilliseconds(1000);
    var invalid: CallContext = .{ .abi_version = abi.abi_version - 1, .handle = @ptrFromInt(1), .input = &deadline, .input_contract = .of(Deadline) };
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(function_table.drain_sql_connections(&invalid)));
    invalid.abi_version = abi.abi_version;
    invalid.input_contract = .of(u64);
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(function_table.drain_sql_connections(&invalid)));
    invalid.input_contract = .of(Deadline);
    invalid.input = null;
    try std.testing.expectEqual(error.InvalidArgument, abi.errorFromStatus(function_table.drain_sql_connections(&invalid)));
    const Stub = struct {
        fn status(_: *anyopaque) anyerror!metadata_api.MetadataStatus {
            return error.TestUnexpectedStatusRead;
        }
    };
    var token: u8 = 0;
    var state: ServerState = .{
        .owner_alloc = std.testing.allocator,
        .server = server_mod.ApiHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &token, .vtable = &.{ .status = Stub.status } }, null, null),
        .request_alloc_abi = undefined,
    };
    defer state.server.deinit();
    try std.testing.expect(!state.server.sql_command_upkeep_closing.load(.acquire));
    const valid: CallContext = .{ .abi_version = abi.abi_version, .handle = &state, .input = &deadline, .input_contract = .of(Deadline) };
    try std.testing.expect(function_table.drain_sql_connections(&valid).isOk());
    try std.testing.expect(state.server.sql_command_upkeep_closing.load(.acquire));
    try std.testing.expect(function_table.drain_sql_connections(&valid).isOk());
}

test "API kernel binds both agent stores through the advertised function table" {
    const jobs = @import("../metadata/job_state.zig");
    const Backend = struct {
        owns: bool = false,

        fn status(_: *anyopaque) !@import("../metadata/api.zig").MetadataStatus {
            return error.ReadUnavailable;
        }
        fn acquire(raw: *anyopaque) !jobs.WorkToken {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.owns) return error.NotLeader;
            return .{ .group = 901, .node = 11, .generation = 4, .incarnation = "0123456789abcdef0123456789abcdef".*, .engine = .quepaxa };
        }
        fn publish(_: *anyopaque, _: jobs.WorkToken, _: []const u8, _: ?[]const u8, _: []const u8) !bool {
            return error.UnexpectedMutation;
        }
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8) !?[]u8 {
            return null;
        }
        fn scan(_: *anyopaque, _: std.mem.Allocator, _: ?[]const u8) ![]u8 {
            return error.UnexpectedScan;
        }
        fn cas(_: *anyopaque, _: []const u8, _: ?[]const u8, _: []const u8, _: u64) !bool {
            return error.UnexpectedMutation;
        }
    };
    const a = std.testing.allocator;
    var backend = Backend{};
    var state = ServerState{ .owner_alloc = a, .request_alloc_abi = undefined, .server = server_mod.ApiHttpServer.init(a, .{ .deployment_mode = .distributed }, .{ .ptr = &backend, .vtable = &.{ .status = Backend.status } }, null, null) };
    defer state.server.deinit();
    var group: jobs.FencedAgentGroup = .{ .persistence = jobs.Persistence.fromLocal(&backend, .{ .get = Backend.get, .scan = Backend.scan, .cas = Backend.cas }), .work_methods = jobs.GroupWorkAuthority.adapt(.{ .acquire = Backend.acquire, .publish = Backend.publish }) };
    const table = getFunctionTable();
    try std.testing.expect(abi.validFunctionTable(table, abi.Capability.agent_job_group));
    var call = CallContext{ .abi_version = abi.abi_version, .handle = &state, .input = &group, .input_contract = .of(jobs.Persistence), .output = null, .output_contract = .of(void) };
    try std.testing.expect(!table.attach_agent_job_group(&call).isOk());
    call.input_contract = .of(jobs.FencedAgentGroup);
    group.persistence.version = 0;
    try std.testing.expectEqual(error.UnsupportedVersion, abi.errorFromStatus(table.attach_agent_job_group(&call)));
    group.persistence.version = 1;
    try std.testing.expect(table.attach_agent_job_group(&call).isOk());
    try std.testing.expect(!state.server.agentJobDriverPermitted());
    backend.owns = true;
    try std.testing.expect(state.server.agentJobDriverPermitted());
    const token = try Backend.acquire(&backend);
    try std.testing.expectEqual(token, try state.server.retrieval_job_store.work_authority.?.acquire());
    var record: @import("research_jobs.zig").Record = .{ .job_id = "running", .owner = "alice", .request = "{}", .state = .running, .created_at_ms = 1, .updated_at_ms = 1, .expires_at_ms = 100, .lease_until_ms = 50, .lease_term = token.generation, .lease_token = token };
    try std.testing.expect(try state.server.research_job_store.hasActiveLease(record, 1));
    record.lease_token.?.incarnation = "11111111111111111111111111111111".*;
    try std.testing.expect(!try state.server.research_job_store.hasActiveLease(record, 1));
    try std.testing.expectEqual(error.Conflict, abi.errorFromStatus(table.attach_agent_job_group(&call)));
    try std.testing.expect(!state.server.document_job_store.independent_work_group);
}
