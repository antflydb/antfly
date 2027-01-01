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

//! Internal compiled boundary for the public API/storage server. Production
//! runtime units own only opaque handles; test builds retain the direct server
//! type for focused coverage.

const builtin = @import("builtin");
const std = @import("std");
const runtime_http_bridge = @import("antfly_runtime_abi").http_bridge;
const abi = @import("kernel_abi.zig");
const server_mod = @import("antfly_source_root").antfly_sources.http_server;
const handler_mod = @import("httpx_handler.zig");
const table_reads = @import("antfly_local_sources").api_table_read_source;
const table_writes = @import("antfly_local_sources").api_table_write_source;
const restore_jobs = @import("restore_jobs.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const hot_standby_http_operation = @import("../storage/hot_standby/http_operation.zig");
const httpx = @import("httpx");
const internal_routes = @import("../internal/routes.zig");

const CreateContext = abi.CreateContext;
const CallContext = abi.CallContext;
const HandlerCreateContext = abi.HandlerCreateContext;
const direct_codegen = builtin.is_test;

const BoundaryAllocator = struct {
    allocator: std.mem.Allocator,
    abi_allocator: abi.memory_abi.Allocator,
};

extern fn antfly_api_kernel_get_function_table() callconv(.c) *const abi.FunctionTable;

fn callError(status: abi.Status) !void {
    if (status.isOk()) return;
    return abi.errorFromStatus(status);
}

fn validateFunctionTable() !*const abi.FunctionTable {
    const table = antfly_api_kernel_get_function_table();
    if (!abi.validFunctionTable(
        table,
        abi.Capability.core | abi.Capability.inference_admission_stats,
    ))
        return error.UnsupportedVersion;
    return table;
}

pub const ApiHttpServer = if (direct_codegen) server_mod.ApiHttpServer else OpaqueApiHttpServer;
pub const HttpxHandler = if (direct_codegen) handler_mod.AntflyApiHandler else OpaqueHttpxHandler;

pub const GeneratedDagPublicationInput = abi.GeneratedDagPublicationInput;

pub fn driveGeneratedGraphPublication(server: *ApiHttpServer, in: GeneratedDagPublicationInput) !bool {
    if (comptime direct_codegen) return @import("generated_graph_publication.zig").driveGeneratedGraphPublication(server, in);
    if (!abi.validFunctionTable(server.functions, abi.Capability.generated_dag_publication)) return error.GraphConstraintNotReady;
    var result = false;
    try callFallible(GeneratedDagPublicationInput, bool, server.functions.generated_dag_publication, server.opaque_handle, &in, &result);
    return result;
}

const OpaqueApiHttpServer = struct {
    opaque_handle: *anyopaque,
    functions: *const abi.FunctionTable,
    boundary_allocator: *BoundaryAllocator,
    alloc: std.mem.Allocator,
    cfg: server_mod.ApiHttpServerConfig,

    pub const RequestStats = @import("server_contract.zig").RequestStats;
    pub const AdmissionStats = server_mod.RequestAdmission.Stats;

    pub fn initWithConfig(
        owner_alloc: std.mem.Allocator,
        cfg: server_mod.ApiHttpServerConfig,
        source: server_mod.StatusSource,
        read_source: ?table_reads.TableReadSource,
        write_source: ?table_writes.TableWriteSource,
    ) !OpaqueApiHttpServer {
        return createOpaqueServer(owner_alloc, cfg, source, read_source, write_source, true);
    }

    pub fn initWithProcessRequestAllocator(
        owner_alloc: std.mem.Allocator,
        cfg: server_mod.ApiHttpServerConfig,
        source: server_mod.StatusSource,
        read_source: ?table_reads.TableReadSource,
        write_source: ?table_writes.TableWriteSource,
    ) OpaqueApiHttpServer {
        return createOpaqueServer(owner_alloc, cfg, source, read_source, write_source, false) catch
            @panic("API kernel allocation failed");
    }

    pub fn initWithProcessRequestAllocatorFallible(
        owner_alloc: std.mem.Allocator,
        cfg: server_mod.ApiHttpServerConfig,
        source: server_mod.StatusSource,
        read_source: ?table_reads.TableReadSource,
        write_source: ?table_writes.TableWriteSource,
    ) !OpaqueApiHttpServer {
        return createOpaqueServer(owner_alloc, cfg, source, read_source, write_source, false);
    }

    pub fn deinit(self: *OpaqueApiHttpServer) void {
        const boundary_allocator = self.boundary_allocator;
        const allocator = boundary_allocator.allocator;
        self.functions.destroy(self.opaque_handle);
        allocator.destroy(boundary_allocator);
        self.* = undefined;
    }

    pub fn requestStats(self: *OpaqueApiHttpServer) RequestStats {
        var out: RequestStats = undefined;
        callInfallible(void, RequestStats, self.functions.request_stats, self.opaque_handle, null, &out);
        return out;
    }

    pub fn pgwireStats(self: *const OpaqueApiHttpServer) ?@import("server_contract.zig").PgwireStats {
        if (!abi.validFunctionTable(self.functions, abi.Capability.pgwire_stats)) return null;
        var out: ?@import("server_contract.zig").PgwireStats = null;
        callInfallible(void, @TypeOf(out), self.functions.pgwire_stats, self.opaque_handle, null, &out);
        return out;
    }

    pub fn queryAdmissionStats(self: *const OpaqueApiHttpServer) AdmissionStats {
        var out: AdmissionStats = undefined;
        callInfallible(void, AdmissionStats, self.functions.query_admission_stats, self.opaque_handle, null, &out);
        return out;
    }

    pub fn writeAdmissionStats(self: *const OpaqueApiHttpServer) AdmissionStats {
        var out: AdmissionStats = undefined;
        callInfallible(void, AdmissionStats, self.functions.write_admission_stats, self.opaque_handle, null, &out);
        return out;
    }

    pub fn inferenceAdmissionStats(self: *const OpaqueApiHttpServer) AdmissionStats {
        var out: AdmissionStats = undefined;
        callInfallible(void, AdmissionStats, self.functions.inference_admission_stats, self.opaque_handle, null, &out);
        return out;
    }

    pub fn setAntflyProvider(self: *OpaqueApiHttpServer, provider: ?managed_embedder.AntflyProvider) void {
        var input = provider;
        callInfallible(?managed_embedder.AntflyProvider, void, self.functions.set_provider, self.opaque_handle, &input, null);
    }

    pub fn setHotStandbyInternalExecutor(self: *OpaqueApiHttpServer, executor_value: ?hot_standby_http_operation.Executor) void {
        var input = executor_value;
        callInfallible(?hot_standby_http_operation.Executor, void, self.functions.set_ha_executor, self.opaque_handle, &input, null);
    }

    pub fn lakeStreamOwnerOptions(self: *OpaqueApiHttpServer, request: @import("lake_source_owner.zig").OptionsInput) !@import("lake_source_owner.zig").Options {
        if (!abi.validFunctionTable(self.functions, abi.Capability.lake_stream_owner)) return error.UnsupportedReplicationRoute;
        const owner = @import("lake_source_owner.zig");
        var input = request;
        var result: owner.Options = undefined;
        try callFallible(owner.OptionsInput, owner.Options, self.functions.lake_stream_owner_options, self.opaque_handle, &input, &result);
        return result;
    }

    pub fn attachRestoreJobRuntimeStore(self: *OpaqueApiHttpServer, store: *backend_erased.Store) !void {
        try callFallible(backend_erased.Store, void, self.functions.attach_runtime_restore_store, self.opaque_handle, store, null);
    }

    pub fn attachAgentJobGroup(self: *OpaqueApiHttpServer, group: @import("../metadata/job_state.zig").FencedAgentGroup) !void {
        if (!abi.validFunctionTable(self.functions, abi.Capability.agent_job_group)) return error.UnsupportedVersion;
        try callFallible(@TypeOf(group), void, self.functions.attach_agent_job_group, self.opaque_handle, &group, null);
    }

    pub fn attachReplicatedRestoreJobStore(self: *OpaqueApiHttpServer, persistence: restore_jobs.ReplicatedPersistence) !void {
        var input = persistence;
        try callError(self.functions.attach_replicated_restore_store(abi.abi_version, self.opaque_handle, &input));
    }

    pub fn authorizeSqlLock(self: *OpaqueApiHttpServer, value: @import("sql/session/data_locks.zig").AuthorizationInput) !@import("antfly_local_sources").storage_pessimistic_lock_control.Command {
        const Input = @import("sql/session/data_locks.zig").AuthorizationInput;
        const Output = @import("antfly_local_sources").storage_pessimistic_lock_control.Command;
        var result: Output = undefined;
        try callFallible(Input, Output, self.functions.authorize_sql_lock, self.opaque_handle, &value, &result);
        return result;
    }

    pub fn executeQueryPopulationJob(self: *OpaqueApiHttpServer, alloc: std.mem.Allocator, context: @import("antfly_local_sources").api_operation.RequestContext, request: @import("../metadata/query_population_job.zig").Request) ![]u8 {
        const Input = @import("../metadata/query_population_job.zig").Input;
        const value: Input = .{ .alloc = alloc, .context = context, .request = request };
        var result: []u8 = undefined;
        try callFallible(Input, []u8, self.functions.query_population_job, self.opaque_handle, &value, &result);
        return result;
    }

    pub fn resumeRestoreJobsOnce(self: *OpaqueApiHttpServer) !void {
        try callFallible(void, void, self.functions.resume_restore_jobs, self.opaque_handle, null, null);
    }

    pub fn pollRestoreJobsOnce(self: *OpaqueApiHttpServer) !void {
        try callFallible(void, void, self.functions.poll_restore_jobs, self.opaque_handle, null, null);
    }

    pub fn prepareRestoreLeadership(self: *OpaqueApiHttpServer, term: u64) !void {
        var input = term;
        try callFallible(u64, void, self.functions.prepare_restore_leadership, self.opaque_handle, &input, null);
    }

    pub fn drainSqlConnections(self: *OpaqueApiHttpServer, deadline: @import("../common/runtime_lifecycle.zig").ShutdownDeadline) !void {
        try callFallible(@import("../common/runtime_lifecycle.zig").ShutdownDeadline, void, self.functions.drain_sql_connections, self.opaque_handle, &deadline, null);
    }

    pub fn executeContextStatement(self: *OpaqueApiHttpServer, alloc: std.mem.Allocator, owner_table_id: u64, source_table_id: u64, source_table: []const u8, limit: u32, request: []const u8) !abi.ContextStatementPage {
        if (!abi.validFunctionTable(self.functions, abi.Capability.context_statement)) return error.ContextSearchUnavailable;
        const in: abi.ContextStatementInput = .{ .allocator = alloc, .owner_table_id = owner_table_id, .source_table_id = source_table_id, .source_table = source_table, .limit = limit, .request = request };
        var out: abi.ContextStatementOutput = .{};
        try callFallible(abi.ContextStatementInput, abi.ContextStatementOutput, self.functions.context_statement, self.opaque_handle, &in, &out);
        return out.result;
    }

    pub fn runCatalogRecovery(self: *OpaqueApiHttpServer, task: abi.CatalogRecoveryInput) !void {
        try callFallible(abi.CatalogRecoveryInput, void, self.functions.run_catalog_recovery, self.opaque_handle, &task, null);
    }

    pub fn scheduleSessionMaintenance(self: *OpaqueApiHttpServer) !void {
        try callFallible(void, void, self.functions.schedule_session_maintenance, self.opaque_handle, null, null);
    }

    pub fn storageMaintenanceExclusiveActive(self: *const OpaqueApiHttpServer) bool {
        var out = false;
        callInfallible(void, bool, self.functions.storage_maintenance_active, self.opaque_handle, null, &out);
        return out;
    }

    /// Opaque servers bind the source from inside `create`, after the heap-owned
    /// kernel server reaches its stable address. Keep the direct and opaque
    /// call sites uniform without exposing a kernel-owned cache pointer.
    pub fn bindIncomingGraphRoutes(self: *OpaqueApiHttpServer, source: table_reads.TableReadSource) void {
        _ = self;
        _ = source;
    }

    pub fn checkReady(self: *OpaqueApiHttpServer) !void {
        try callFallible(void, void, self.functions.check_ready, self.opaque_handle, null, null);
    }

    pub fn authorizeInferenceRequest(
        self: *OpaqueApiHttpServer,
        request: server_mod.AuthenticatedRequest,
        permission: abi.InferencePermission,
    ) !abi.AuthorizationDecision {
        var decision: abi.AuthorizationDecision = undefined;
        try callError(self.functions.authorize_inference(&.{
            .abi_version = abi.abi_version,
            .handle = self.opaque_handle,
            .authorization = abi.OptionalBytes.init(request.authorization),
            .trusted_principal = abi.OptionalBytes.init(request.trusted_principal),
            .permission = permission,
            .out_decision = &decision,
        }));
        return decision;
    }
};

fn withRequestForwardLane(raw: *anyopaque, context: *anyopaque, callback: abi.RequestForwardLaneSource.Callback) callconv(.c) bool {
    const runtime: *@import("antfly_local_sources").storage_background_runtime.BackendRuntime = @ptrCast(@alignCast(raw));
    var lane = runtime.acquireDedicatedRequestForwardLane() catch return false;
    defer lane.release();
    const io = lane.io();
    const borrow: abi.native_abi.IoBorrow = .init(&io);
    callback(context, &borrow);
    return true;
}

fn createOpaqueServer(
    owner_alloc: std.mem.Allocator,
    cfg: server_mod.ApiHttpServerConfig,
    source: server_mod.StatusSource,
    read_source: ?table_reads.TableReadSource,
    write_source: ?table_writes.TableWriteSource,
    fallible: bool,
) !OpaqueApiHttpServer {
    const functions = try validateFunctionTable();
    var cfg_copy = cfg;
    const session_borrow: ?abi.native_abi.IoBorrow = if (cfg.session_directory_key) |key| .init(&key.io) else null;
    const api_io = if (cfg.backend_runtime) |runtime| runtime.apiIo() else null;
    const api_network_io = if (cfg.backend_runtime) |runtime| runtime.apiNetworkIo() else null;
    const api_filesystem_io = if (cfg.backend_runtime) |runtime| runtime.apiFilesystemIo() else null;
    const durable_io = if (cfg.backend_runtime) |runtime| runtime.io() else null;
    const api_borrow: ?abi.native_abi.IoBorrow = if (api_io) |io| .init(&io) else null;
    const api_network_borrow: ?abi.native_abi.IoBorrow = if (api_network_io) |io| .init(&io) else null;
    const api_filesystem_borrow: ?abi.native_abi.IoBorrow = if (api_filesystem_io) |io| .init(&io) else null;
    const durable_borrow: ?abi.native_abi.IoBorrow = if (durable_io) |io| .init(&io) else null;
    const request_forward: ?abi.RequestForwardLaneSource = if (cfg.backend_runtime) |runtime|
        .{ .context = runtime, .with_lane = withRequestForwardLane }
    else
        null;
    const runtime_io: abi.RuntimeIoBorrows = .{
        .request_forward = if (request_forward) |*lane_source| lane_source else null,
        .api = if (api_borrow) |*borrow| borrow else null,
        .api_network = if (api_network_borrow) |*borrow| borrow else null,
        .api_filesystem = if (api_filesystem_borrow) |*borrow| borrow else null,
        .durable = if (durable_borrow) |*borrow| borrow else null,
    };
    var source_copy = source;
    var reads_copy = read_source;
    var writes_copy = write_source;
    var handle: ?*anyopaque = null;
    var request_alloc_abi: ?*const abi.memory_abi.Allocator = null;
    const boundary_allocator = try owner_alloc.create(BoundaryAllocator);
    errdefer owner_alloc.destroy(boundary_allocator);
    boundary_allocator.allocator = owner_alloc;
    boundary_allocator.abi_allocator = .fromStd(&boundary_allocator.allocator);
    const status = functions.create(&.{
        .abi_version = abi.abi_version,
        .owner_alloc = &boundary_allocator.abi_allocator,
        .cfg = &cfg_copy,
        .cfg_contract = .of(server_mod.ApiHttpServerConfig),
        .runtime_io = if (cfg.backend_runtime != null) &runtime_io else null,
        .session_io = if (session_borrow) |*borrow| borrow else null,
        .source = &source_copy,
        .source_contract = .of(server_mod.StatusSource),
        .table_reads = &reads_copy,
        .table_reads_contract = .of(?table_reads.TableReadSource),
        .table_writes = &writes_copy,
        .table_writes_contract = .of(?table_writes.TableWriteSource),
        .flags = if (fallible) CreateContext.fallible_init else 0,
        .out_handle = &handle,
        .out_request_alloc = &request_alloc_abi,
    });
    try callError(status);
    const owned_handle = handle orelse return error.ApiKernelOperationFailed;
    const owned_request_alloc = request_alloc_abi orelse {
        functions.destroy(owned_handle);
        return error.ApiKernelOperationFailed;
    };
    return .{
        .opaque_handle = owned_handle,
        .functions = functions,
        .boundary_allocator = boundary_allocator,
        .alloc = owned_request_alloc.asStd(),
        .cfg = cfg,
    };
}

fn callFallible(
    comptime Input: type,
    comptime Output: type,
    function: *const fn (*const CallContext) callconv(.c) abi.Status,
    handle: *anyopaque,
    input: ?*const Input,
    output: ?*Output,
) !void {
    try callError(function(&.{
        .abi_version = abi.abi_version,
        .handle = handle,
        .input = if (input) |value| @ptrCast(value) else null,
        .input_contract = .of(Input),
        .output = if (output) |value| @ptrCast(value) else null,
        .output_contract = .of(Output),
    }));
}

fn callInfallible(
    comptime Input: type,
    comptime Output: type,
    function: *const fn (*const CallContext) callconv(.c) abi.Status,
    handle: *anyopaque,
    input: ?*const Input,
    output: ?*Output,
) void {
    callFallible(Input, Output, function, handle, input, output) catch @panic("infallible API kernel call failed");
}

pub const HandlerStats = abi.HandlerStats;

const OpaqueHttpxHandler = struct {
    const RouteSelection = union(enum) {
        all,
        all_without_probes,
        metadata: struct { probes: bool, agent_mcp: bool },
    };

    handle: *anyopaque,
    functions: *const abi.FunctionTable,
    alloc: ?std.mem.Allocator = null,
    runtime_routes: std.ArrayListUnmanaged(*RuntimeRoute) = .empty,

    pub fn initRuntime(self: *OpaqueHttpxHandler, alloc: std.mem.Allocator) !void {
        try callFallible(void, void, self.functions.handler_init, self.handle, null, null);
        self.alloc = alloc;
    }

    pub fn stats(self: *const OpaqueHttpxHandler) HandlerStats {
        var out: HandlerStats = undefined;
        callInfallible(void, HandlerStats, self.functions.handler_stats, self.handle, null, &out);
        return out;
    }

    pub fn registerRoutes(self: *OpaqueHttpxHandler, server: *httpx.Server) !void {
        return self.registerRoutesWithOptions(server, .all);
    }

    pub fn registerRoutesWithoutProbes(self: *OpaqueHttpxHandler, server: *httpx.Server) !void {
        return self.registerRoutesWithOptions(server, .all_without_probes);
    }

    pub fn registerGeneratedRoutesWithProbes(self: *OpaqueHttpxHandler, server: *httpx.Server, agent_mcp: bool) !void {
        return self.registerRoutesWithOptions(server, .{ .metadata = .{ .probes = true, .agent_mcp = agent_mcp } });
    }

    pub fn registerGeneratedRoutesWithoutProbes(self: *OpaqueHttpxHandler, server: *httpx.Server, agent_mcp: bool) !void {
        return self.registerRoutesWithOptions(server, .{ .metadata = .{ .probes = false, .agent_mcp = agent_mcp } });
    }

    fn installHostInternalServiceAuth(self: *OpaqueHttpxHandler, server: *httpx.Server) !void {
        if (!abi.validFunctionTable(self.functions, abi.Capability.internal_service_ingress))
            return error.UnsupportedVersion;
        try server.use(httpx.Middleware.bind(
            "antfly-host-internal-service-auth",
            self,
            enforceHostInternalServiceAuth,
        ));
    }

    fn enforceHostInternalServiceAuth(
        self: *OpaqueHttpxHandler,
        context: *httpx.Context,
        next: *httpx.Next,
    ) !httpx.Response {
        if (!requiresHostInternalServicePrincipal(context.request.uri.path)) return next.call(context);

        const source_headers = context.request.headers.iterator();
        const headers = try context.allocator.alloc(abi.HeaderView, source_headers.len);
        defer context.allocator.free(headers);
        for (source_headers, 0..) |header, i| {
            headers[i] = .{ .name = abi.Bytes.init(header.name), .value = abi.Bytes.init(header.value) };
        }
        const request_view: abi.HttpRequestView = .{
            // Internal-service authorization is method independent. Preserve
            // supported methods and use GET as a transport placeholder for an
            // unsupported method so authentication still precedes the 405.
            .method = switch (context.request.method) {
                .GET => .get,
                .POST => .post,
                .PUT => .put,
                .DELETE => .delete,
                else => .get,
            },
            .path = abi.Bytes.init(context.request.uri.path),
            .query = abi.OptionalBytes.init(context.request.uri.query),
            .headers_ptr = if (headers.len == 0) null else headers.ptr,
            .headers_len = headers.len,
        };
        var response_handle: ?*anyopaque = null;
        var response_view: abi.HttpResponseView = undefined;
        var legacy_accepted: u8 = 0;
        const borrowed_io = context.io;
        try callError(self.functions.handler_authorize_internal_service(&.{
            .abi_version = abi.abi_version,
            .handler_handle = self.handle,
            .request = &request_view,
            .executor = .init(&borrowed_io),
            .out_response_handle = &response_handle,
            .out_response = &response_view,
            .out_legacy_accepted = &legacy_accepted,
        }));
        if (response_handle) |owned_handle|
            return copyKernelResponse(context, self.functions, owned_handle, response_view);

        var response = try next.call(context);
        errdefer response.deinit();
        if (legacy_accepted != 0)
            try response.headers.set("X-Antfly-Internal-Auth", "legacy-migration");
        return response;
    }

    fn registerRoutesWithOptions(self: *OpaqueHttpxHandler, server: *httpx.Server, selection: RouteSelection) !void {
        if (!abi.validFunctionTable(self.functions, abi.Capability.route_manifest)) return error.UnsupportedVersion;
        if (self.runtime_routes.items.len != 0) return error.RoutesAlreadyRegistered;
        const alloc = self.alloc orelse return error.ApiKernelNotInitialized;
        var entries_ptr: ?[*]const abi.RouteManifestEntry = null;
        var entries_len: usize = 0;
        try callError(self.functions.handler_route_manifest(&.{
            .abi_version = abi.abi_version,
            .handler_handle = self.handle,
            .out_entries = &entries_ptr,
            .out_len = &entries_len,
        }));
        const entries = if (entries_ptr) |ptr| ptr[0..entries_len] else &.{};
        for (entries) |entry| {
            const path = entry.path.slice();
            const is_probe = std.mem.eql(u8, path, "/healthz") or std.mem.eql(u8, path, "/readyz");
            const is_generated = isMetadataApiPath(path);
            switch (selection) {
                .all => {},
                .all_without_probes => if (is_probe) continue,
                .metadata => |options| {
                    if (!is_generated and !(options.probes and is_probe) and
                        !(options.agent_mcp and std.mem.eql(u8, path, @import("http_routes.zig").Routes.mcp_v1))) continue;
                },
            }
            const route = try alloc.create(RuntimeRoute);
            errdefer alloc.destroy(route);
            route.* = .{
                .functions = self.functions,
                .kernel_route_handle = entry.route_handle,
                .request_body = entry.request_body,
                .streaming_response = entry.streaming_response != 0,
            };
            try self.runtime_routes.append(alloc, route);
            errdefer _ = self.runtime_routes.pop();
            const method: httpx.Method = switch (entry.method) {
                .get => .GET,
                .post => .POST,
                .put => .PUT,
                .delete => .DELETE,
                .patch => .PATCH,
            };
            if (entry.request_body == .streaming_raw) {
                try server.routeStreamingRawWithData(method, path, runtimeApiHttpHandler, route);
                continue;
            }
            if (method == .PUT) if (@import("http_routes.zig").privacyMutationBodyLimit(path)) |limit| {
                try server.routeWithDataAndBodyLimit(method, path, runtimeApiHttpHandler, route, limit);
                continue;
            };
            if (method == .POST) {
                if (@import("http_routes.zig").publicPostBodyLimit(path)) |limit| {
                    try server.routeWithDataAndBodyLimit(method, path, runtimeApiHttpHandler, route, limit);
                    continue;
                }
            }
            try server.routeWithData(method, path, runtimeApiHttpHandler, route);
        }
    }

    pub fn deinit(self: *OpaqueHttpxHandler) void {
        if (self.alloc) |alloc| {
            for (self.runtime_routes.items) |route| alloc.destroy(route);
            self.runtime_routes.deinit(alloc);
        }
        self.functions.handler_destroy(self.handle);
        self.* = undefined;
    }
};

fn requiresHostInternalServicePrincipal(path: []const u8) bool {
    const in_internal_namespace = std.mem.eql(u8, path, internal_routes.base) or
        std.mem.startsWith(u8, path, internal_routes.base ++ "/");
    const hot_standby_exempt = std.mem.eql(u8, path, internal_routes.standby) or
        std.mem.startsWith(u8, path, internal_routes.standby ++ "/") or
        std.mem.eql(u8, path, internal_routes.legacy_standby) or
        std.mem.startsWith(u8, path, internal_routes.legacy_standby ++ "/");
    return in_internal_namespace and !hot_standby_exempt;
}

const RuntimeRoute = struct {
    functions: *const abi.FunctionTable,
    kernel_route_handle: *anyopaque,
    request_body: abi.RequestBodyMode,
    streaming_response: bool,
};

fn runtimeApiHttpHandler(context: *httpx.Context) anyerror!httpx.Response {
    const route: *const RuntimeRoute = @ptrCast(@alignCast(context.route_data orelse return error.ApiKernelUnavailable));
    const source_headers = context.request.headers.iterator();
    const headers = try context.allocator.alloc(abi.HeaderView, source_headers.len);
    defer context.allocator.free(headers);
    for (source_headers, 0..) |header, i| {
        headers[i] = .{ .name = abi.Bytes.init(header.name), .value = abi.Bytes.init(header.value) };
    }
    const params = try context.allocator.alloc(abi.RouteParamView, context.params.len);
    defer context.allocator.free(params);
    for (context.params, 0..) |param, i| {
        params[i] = .{ .name = abi.Bytes.init(param.name), .value = abi.Bytes.init(param.value) };
    }

    var response_handle: ?*anyopaque = null;
    var response_view: abi.HttpResponseView = undefined;
    const request_view: abi.HttpRequestView = .{
        .method = switch (context.request.method) {
            .GET => .get,
            .POST => .post,
            .PUT => .put,
            .DELETE => .delete,
            .PATCH => .patch,
            else => return error.MethodNotAllowed,
        },
        .path = abi.Bytes.init(context.request.uri.path),
        .query = abi.OptionalBytes.init(context.request.uri.query),
        .headers_ptr = if (headers.len == 0) null else headers.ptr,
        .headers_len = headers.len,
        .params_ptr = if (params.len == 0) null else params.ptr,
        .params_len = params.len,
        .body = abi.OptionalBytes.init(context.request.body),
        .authorization = abi.OptionalBytes.init(context.request.headers.get("Authorization")),
        .content_type = abi.OptionalBytes.init(context.request.headers.get("Content-Type")),
    };
    var transport = runtime_http_bridge.Outbound{ .context = context };
    const borrowed_io = context.io;
    const body_source = if (route.request_body != .none) transport.bodySource() else abi.RequestBodySource{};
    try callError(route.functions.handler_handle_http(&.{
        .abi_version = abi.abi_version,
        .route_handle = route.kernel_route_handle,
        .request = &request_view,
        .cancellation = transport.cancellation(),
        .body_source = body_source,
        .stream = if (route.streaming_response) transport.stream() else .{},
        .executor = .init(&borrowed_io),
        .out_response_handle = &response_handle,
        .out_response = &response_view,
    }));
    return copyKernelResponse(
        context,
        route.functions,
        response_handle orelse return error.RuntimeBoundaryFailure,
        response_view,
    );
}

fn copyKernelResponse(
    context: *httpx.Context,
    functions: *const abi.FunctionTable,
    owned_response_handle: *anyopaque,
    response_view: abi.HttpResponseView,
) !httpx.Response {
    defer functions.handler_destroy_http_response(owned_response_handle);
    var response = httpx.Response.init(context.allocator, response_view.status);
    errdefer response.deinit();
    if (response_view.content_type.slice()) |content_type|
        try response.headers.set("Content-Type", content_type);
    const response_headers = if (response_view.headers_ptr) |ptr| ptr[0..response_view.headers_len] else &.{};
    for (response_headers) |header| {
        if (response_view.content_type.slice() != null and
            std.ascii.eqlIgnoreCase(header.name.slice(), "Content-Type")) continue;
        try response.headers.append(header.name.slice(), header.value.slice());
    }
    const body = try context.allocator.dupe(u8, response_view.body.slice());
    response.body = body;
    response.body_owned = true;
    return response;
}

/// Installs kernel-owned authentication for host-registered `/internal/v1`
/// routes. Test builds use the direct registrar, which already installs the
/// same middleware; production opaque builds cross the ABI explicitly.
pub fn installHostInternalServiceAuth(handler: *HttpxHandler, server: *httpx.Server) !void {
    if (comptime direct_codegen) return;
    try handler.installHostInternalServiceAuth(server);
}

pub fn createHandler(server: *ApiHttpServer) !HttpxHandler {
    if (comptime direct_codegen) return .{ .api_server = server };
    var handle: ?*anyopaque = null;
    const status = server.functions.handler_create(&.{
        .abi_version = abi.abi_version,
        .api_server_handle = server.opaque_handle,
        .out_handle = &handle,
    });
    try callError(status);
    return .{
        .handle = handle orelse return error.ApiKernelOperationFailed,
        .functions = server.functions,
    };
}

pub fn handlerStats(handler: *const HttpxHandler) HandlerStats {
    if (comptime direct_codegen) {
        const query = handler.api_server.queryAdmissionStats();
        const write = handler.api_server.writeAdmissionStats();
        const inference = handler.api_server.inferenceAdmissionStats();
        const query_body = handler.query_body_admission.stats();
        return .{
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
    }
    return handler.stats();
}

pub fn deinitHandler(handler: *HttpxHandler) void {
    if (comptime direct_codegen) handler.deinitRuntime() else handler.deinit();
}

pub fn setAntflyProvider(server: *ApiHttpServer, provider: ?managed_embedder.AntflyProvider) void {
    if (comptime direct_codegen)
        server.antfly_provider = provider
    else
        server.setAntflyProvider(provider);
}

test "API kernel forward lane reserves owning runtime capacity" {
    const runtime_mod = @import("antfly_local_sources").storage_background_runtime;
    var runtime = try runtime_mod.BackendRuntimeHandle.init(std.testing.allocator, .{
        .backend = .io_threaded,
        .lane_limits = .{ .request_forward = @import("antfly_runtime_fs").threaded_io_limits.sql_request_forward_workers_per_request },
    });
    defer runtime.deinit();

    const Probe = struct {
        owner: *runtime_mod.BackendRuntime,
        called: bool = false,
        busy: bool = false,

        fn invoke(raw: *anyopaque, borrow: *const abi.native_abi.IoBorrow) callconv(.c) void {
            const probe: *@This() = @ptrCast(@alignCast(raw));
            _ = borrow.receive() catch return;
            probe.called = true;
            var additional = probe.owner.acquireDedicatedRequestForwardLane() catch |err| {
                probe.busy = err == error.RequestForwardCapacityUnavailable;
                return;
            };
            additional.release();
        }
    };

    var probe: Probe = .{ .owner = runtime.ptr() };
    try std.testing.expect(withRequestForwardLane(probe.owner, &probe, Probe.invoke));
    try std.testing.expect(probe.called and probe.busy);
    var acquired = try probe.owner.acquireDedicatedRequestForwardLane();
    defer acquired.release();

    var borrowed = try runtime_mod.BackendRuntimeHandle.init(std.testing.allocator, .{
        .backend = .manual,
        .borrowed_io = .{ .general = std.testing.io },
    });
    defer borrowed.deinit();
    try std.testing.expect(!withRequestForwardLane(borrowed.ptr(), &probe, Probe.invoke));
}

test "opaque host middleware protects direct internal routes across the kernel ABI" {
    const FakeKernel = struct {
        var calls: usize = 0;
        var reject = true;
        var legacy = false;

        fn authorize(context: *const abi.InternalServiceAuthContext) callconv(.c) abi.Status {
            calls += 1;
            if (!std.mem.eql(u8, context.request.path.slice(), "/internal/v1/tables/docs"))
                return abi.statusFromError(error.TestUnexpectedResult);
            context.out_legacy_accepted.* = @intFromBool(legacy);
            if (reject) {
                context.out_response_handle.* = @ptrFromInt(1);
                context.out_response.* = .{
                    .status = 401,
                    .body = abi.Bytes.init("unauthorized"),
                };
            } else {
                context.out_response_handle.* = null;
            }
            return .ok;
        }

        fn destroy(_: *anyopaque) callconv(.c) void {}

        fn next(_: *httpx.Next, ctx: *httpx.Context) anyerror!httpx.Response {
            return ctx.status(204).text("");
        }
    };

    var functions: abi.FunctionTable = undefined;
    functions.handler_authorize_internal_service = FakeKernel.authorize;
    functions.handler_destroy_http_response = FakeKernel.destroy;
    var handler = OpaqueHttpxHandler{
        .handle = @ptrFromInt(1),
        .functions = &functions,
    };
    var next_handler = httpx.Next{ ._call = FakeKernel.next };

    var internal_request = try httpx.Request.init(std.testing.allocator, .POST, "/internal/v1/tables/docs");
    defer internal_request.deinit();
    var internal_context = httpx.Context.init(std.testing.allocator, std.testing.io, &internal_request);
    defer internal_context.deinit();

    FakeKernel.calls = 0;
    FakeKernel.reject = true;
    FakeKernel.legacy = false;
    var rejected = try handler.enforceHostInternalServiceAuth(&internal_context, &next_handler);
    defer rejected.deinit();
    try std.testing.expectEqual(@as(u16, 401), rejected.status.code);
    try std.testing.expectEqual(@as(usize, 1), FakeKernel.calls);

    FakeKernel.reject = false;
    FakeKernel.legacy = true;
    var admitted = try handler.enforceHostInternalServiceAuth(&internal_context, &next_handler);
    defer admitted.deinit();
    try std.testing.expectEqual(@as(u16, 204), admitted.status.code);
    try std.testing.expectEqualStrings("legacy-migration", admitted.headers.get("X-Antfly-Internal-Auth").?);

    var public_request = try httpx.Request.init(std.testing.allocator, .GET, "/db/v1/tables");
    defer public_request.deinit();
    var public_context = httpx.Context.init(std.testing.allocator, std.testing.io, &public_request);
    defer public_context.deinit();
    var public_response = try handler.enforceHostInternalServiceAuth(&public_context, &next_handler);
    defer public_response.deinit();
    try std.testing.expectEqual(@as(u16, 204), public_response.status.code);
    try std.testing.expectEqual(@as(usize, 2), FakeKernel.calls);
}

test "linked transport projects the universal request cancellation callback" {
    const FakeKernel = struct {
        var saw_cancellation = false;

        fn handle(context: *const abi.HttpHandleContext) callconv(.c) abi.Status {
            saw_cancellation = context.cancellation.requested();
            context.out_response_handle.* = @ptrFromInt(1);
            context.out_response.* = .{
                .status = 200,
                .body = abi.Bytes.init("ok"),
            };
            return .ok;
        }

        fn destroy(_: *anyopaque) callconv(.c) void {}
    };

    var functions: abi.FunctionTable = undefined;
    functions.handler_handle_http = FakeKernel.handle;
    functions.handler_destroy_http_response = FakeKernel.destroy;
    var route = RuntimeRoute{
        .functions = &functions,
        .kernel_route_handle = @ptrFromInt(1),
        .request_body = .none,
        .streaming_response = false,
    };
    var request = try httpx.Request.init(std.testing.allocator, .GET, "http://127.0.0.1/healthz");
    defer request.deinit();
    var context = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer context.deinit();
    var cancellation = std.atomic.Value(bool).init(true);
    context.cancellation = &cancellation;
    context.h1_has_buffered_input = true;
    context.route_data = &route;

    var response = try runtimeApiHttpHandler(&context);
    defer response.deinit();
    try std.testing.expectEqual(@as(u16, 200), response.status.code);
    try std.testing.expectEqualStrings("ok", response.body.?);
    try std.testing.expect(FakeKernel.saw_cancellation);
}

test "linked transport admits a streaming body before the kernel pulls it" {
    const BodyState = struct {
        calls: usize = 0,

        fn readAll(raw: ?*anyopaque) !?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return error.TestUnexpectedResult));
            self.calls += 1;
            return "deferred body";
        }
    };
    const FakeKernel = struct {
        var observed_state: ?*BodyState = null;
        var body_calls_before_dispatch: usize = 0;
        var saw_streaming_source = false;
        var saw_body = false;

        fn handle(context: *const abi.HttpHandleContext) callconv(.c) abi.Status {
            body_calls_before_dispatch = observed_state.?.calls;
            saw_streaming_source = context.body_source.streaming != 0;
            var body: abi.OptionalBytes = .{};
            const callback = context.body_source.read_all orelse return abi.statusFromError(error.InvalidArgument);
            if (callback(context.body_source.context, &body) != .ok) return abi.statusFromError(error.BodyReadFailed);
            saw_body = if (body.slice()) |bytes| std.mem.eql(u8, bytes, "deferred body") else false;
            context.out_response_handle.* = @ptrFromInt(1);
            context.out_response.* = .{ .status = 200, .body = abi.Bytes.init("ok") };
            return .ok;
        }

        fn destroy(_: *anyopaque) callconv(.c) void {}
    };

    var functions: abi.FunctionTable = undefined;
    functions.handler_handle_http = FakeKernel.handle;
    functions.handler_destroy_http_response = FakeKernel.destroy;
    var route = RuntimeRoute{
        .functions = &functions,
        .kernel_route_handle = @ptrFromInt(1),
        .request_body = .buffered,
        .streaming_response = false,
    };
    var request = try httpx.Request.init(std.testing.allocator, .POST, "http://127.0.0.1/db/v1/query");
    defer request.deinit();
    var context = httpx.Context.init(std.testing.allocator, std.testing.io, &request);
    defer context.deinit();
    var body_state = BodyState{};
    FakeKernel.observed_state = &body_state;
    defer FakeKernel.observed_state = null;
    context.body_delegate = .{
        .ptr = &body_state,
        .read_all = BodyState.readAll,
        .streaming = true,
    };
    context.route_data = &route;

    var response = try runtimeApiHttpHandler(&context);
    defer response.deinit();
    try std.testing.expectEqual(@as(usize, 0), FakeKernel.body_calls_before_dispatch);
    try std.testing.expect(FakeKernel.saw_streaming_source);
    try std.testing.expect(FakeKernel.saw_body);
    try std.testing.expectEqual(@as(usize, 1), body_state.calls);
}

/// Expose public routes and the protected identity and privacy controls.
/// Keep contextual data-node and group protocols off the metadata listener.
pub fn isMetadataApiPath(path: []const u8) bool {
    const routes = @import("http_routes.zig").Routes;
    return isGeneratedPublicPath(path) or std.mem.startsWith(u8, path, "/identity/v1/directories/") or std.mem.eql(u8, path, routes.privacy_control_pattern) or std.mem.eql(u8, path, routes.privacy_scan_control_pattern);
}

test "identity and privacy controls survive compiled metadata registrar filtering" {
    try std.testing.expect(isMetadataApiPath("/identity/v1/directories/:directory/provision"));
    try std.testing.expect(isMetadataApiPath("/db/v1/tables/:tableName/backup"));
    try std.testing.expect(isMetadataApiPath("/db/v1/databases/:databaseName/namespaces/:namespaceName/tables/:tableName/backup"));
    try std.testing.expect(!isMetadataApiPath("/internal/v1/managed/point-read-v1"));
    try std.testing.expect(!isMetadataApiPath("/identity/v1/unrelated"));
    const routes = @import("http_routes.zig").Routes;
    try std.testing.expect(isMetadataApiPath(routes.privacy_control_pattern));
    try std.testing.expect(isMetadataApiPath(routes.privacy_scan_control_pattern));
    try std.testing.expect(!isMetadataApiPath("/internal/v1/groups/:group_id/tables/:table_name/document-read"));
    try std.testing.expect(!isMetadataApiPath("/internal/v1/tables/:table_name/unrelated"));
}

fn isGeneratedPublicPath(path: []const u8) bool {
    return std.mem.eql(u8, path, "/db/v1") or std.mem.startsWith(u8, path, "/db/v1/") or
        std.mem.eql(u8, path, "/auth/v1") or std.mem.startsWith(u8, path, "/auth/v1/") or
        @import("inference_gateway.zig").ownsPath(path);
}

test "api kernel includes inference gateway in generated public route selection" {
    for (@import("inference_gateway.zig").public_paths) |path| try std.testing.expect(isGeneratedPublicPath(path));
    try std.testing.expect(isGeneratedPublicPath("/db/v1/query"));
    try std.testing.expect(!isGeneratedPublicPath("/ai/v1/models/load"));
    try std.testing.expect(!isGeneratedPublicPath("/internal/groups/1"));
}
