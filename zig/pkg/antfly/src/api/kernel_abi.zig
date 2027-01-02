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

//! Layout-only types shared by the API kernel caller and implementation.
//! Keep this file free of production imports so both codegen units agree on one
//! ABI definition without pulling either implementation across the boundary.

const std = @import("std");
const error_abi = @import("antfly_runtime_abi").error_abi;
const http_abi = @import("antfly_runtime_abi").http_abi;
pub const memory_abi = @import("runtime_memory_abi");
pub const native_abi = @import("antfly_runtime_abi").native_abi;

pub const Status = error_abi.Status;
pub const StatusCode = error_abi.Code;
pub const StatusDetail = error_abi.Detail;
/// Version of the API-kernel control structs below. This is intentionally
/// independent of the status ABI: adding flags/reserved fields must invalidate
/// an older context before the callee reads beyond its layout.
// Version 25 includes qualified source-plan callback ports in server config.
// Version 26 changes routed batch callbacks with source checkpoint mutations.
// Version 27 adds bounded source checkpoint receipt-window batch layouts.
// Version 28 includes qualified checkpoint observation callback ports.
// Version 30 adds the qualified source-scope observation callback.
// Version 31 adds the authenticated source-scope lifecycle control port.
// Version 32 adds the owned authenticated source retirement control port.
// Version 33 fences routed batches with explicit ordinary transaction origin.
// Version 34 fences routed batch producer origin layouts.
// Version 35 fences routed legacy completion producer layouts.
// Version 36 fences table transaction origin layouts and capability guards.
// Version 37 fences producer pre-decision context layouts.
// Version 38 includes the qualified producer-closure observation port.
// Version 39 includes the producer-close submission callback.
// Version 40 includes authenticated original-terminal recovery callbacks.
// Version 41 includes authenticated bounded legacy inventory reads.
// Version 42 includes the optional authenticated pgwire replication factory.
// Version 43 includes the fenced PostgreSQL publication metadata port.
// Version 44 includes the pgwire publication scope for native startup.
// Version 45 adds the artifact history read provider to API configuration.
// Version 46 combines CDC capabilities with SQL native relation and shutdown contracts.
// Version 47 adds request-forward lane reservations, peer configuration and controlled session-store routing access.
// Version 48 adds an explicitly admitted custom SQL peer executor.
// Version 49 uses stable runtime statuses for DAG participant callbacks.
// Version 50 includes transaction pool policy in the pgwire listener configuration.
// Version 51 adds idle transaction expiry to the listener configuration.
// Version 52 adds aggregate pgwire memory limits and listener statistics.
// Version 53 carries request body buffer allocation failures through HTTP callbacks.
// Version 54 carries captured restore work authority in the API context and configuration.
// Version 55 carries the producer work fence into the generated DAG source seal.
// Version 56 carries incarnation-scoped privacy authority through status callbacks.
// Version 57 carries an assigned catalog recovery step and the data router.
// Version 58 binds publication and restore callbacks to stable error codes.
// Version 59 carries one deadline-aware catalog observation through StatusSource.
// Version 60 negotiates metadata ownership of changefeed pressure probes.
// Version 61 imports the session mount's executor independently of the backend.
// Version 62 binds context statement membership to the source and row image.
// Version 63 binds a statement audience to the whole page, including empty results.
// Version 64 carries the caller budget through leader, health and endpoint resolution.
// Version 65 carries the caller’s delivery authorization and checked result consumers.
// Version 66 transports stable owner and participant errors and coordinated cursor counts.
// Version 67 adds conditional managed replica rotation and read-only observations.
pub const abi_version: u32 = 67;
pub const statusFromError = error_abi.statusFromError;
pub const errorFromStatus = error_abi.errorFromStatus;

/// Runs a synchronous callback under a worker reservation in the owning runtime.
pub const RequestForwardLaneSource = extern struct {
    context: *anyopaque,
    with_lane: *const fn (*anyopaque, *anyopaque, Callback) callconv(.c) bool,

    pub const Callback = *const fn (*anyopaque, *const native_abi.IoBorrow) callconv(.c) void;
};

pub const RuntimeIoBorrows = extern struct {
    version: u32 = abi_version,
    struct_size: u32 = @sizeOf(@This()),
    api: ?*const native_abi.IoBorrow = null,
    api_network: ?*const native_abi.IoBorrow = null,
    api_filesystem: ?*const native_abi.IoBorrow = null,
    durable: ?*const native_abi.IoBorrow = null,
    request_forward: ?*const RequestForwardLaneSource = null,
};

pub const CreateContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    flags: u32 = 0,
    owner_alloc: *const memory_abi.Allocator,
    cfg: *const anyopaque,
    cfg_contract: native_abi.TypeContract,
    runtime_io: ?*const RuntimeIoBorrows = null,
    session_io: ?*const native_abi.IoBorrow = null,
    source: *const anyopaque,
    source_contract: native_abi.TypeContract,
    table_reads: *const anyopaque,
    table_reads_contract: native_abi.TypeContract,
    table_writes: *const anyopaque,
    table_writes_contract: native_abi.TypeContract,
    out_handle: *?*anyopaque,
    out_request_alloc: *?*const memory_abi.Allocator,

    pub const fallible_init: u32 = 1 << 0;
};

pub const CallContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    handle: *anyopaque,
    input: ?*const anyopaque = null,
    input_contract: native_abi.TypeContract = .of(void),
    output: ?*anyopaque = null,
    output_contract: native_abi.TypeContract = .of(void),
};

pub const HandlerCreateContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    api_server_handle: *anyopaque,
    out_handle: *?*anyopaque,
};

pub const InferencePermission = enum(c_int) {
    read = 1,
    write = 2,
};

pub const AuthorizationDecision = enum(c_int) {
    allowed = 0,
    unauthorized = 1,
    forbidden = 2,
    not_ready = 3,
    /// Deployment policy rejects public writes; distinct from missing RBAC.
    public_inference_disabled = 4,
};

pub const AuthorizeInferenceContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    handle: *anyopaque,
    authorization: OptionalBytes = .{},
    trusted_principal: OptionalBytes = .{},
    permission: InferencePermission,
    out_decision: *AuthorizationDecision,
};

pub const HttpMethod = http_abi.HttpMethod;
pub const Bytes = http_abi.Bytes;
pub const OptionalBytes = http_abi.OptionalBytes;
pub const HeaderView = http_abi.HeaderView;
pub const RouteParamView = http_abi.RouteParamView;
pub const HttpRequestView = http_abi.HttpRequestView;
pub const HttpResponseView = http_abi.HttpResponseView;
pub const RequestBodyMode = http_abi.RequestBodyMode;
pub const CancellationView = http_abi.CancellationView;
pub const RequestBodySource = http_abi.RequestBodySource;
pub const StreamSink = http_abi.StreamSink;

pub const HttpHandleContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    route_handle: *anyopaque,
    request: *const HttpRequestView,
    cancellation: CancellationView = .{},
    body_source: RequestBodySource = .{},
    stream: StreamSink = .{},
    /// Request-scoped host executor. It must not be retained after the call.
    executor: native_abi.IoBorrow,
    out_response_handle: *?*anyopaque,
    out_response: *HttpResponseView,
};

/// Evaluates the API kernel's internal-service ingress policy for routes that
/// are registered by the host runtime rather than emitted by the kernel route
/// manifest. A null response handle means admission succeeded. The legacy bit
/// asks the host to mark the eventual application response during the bounded
/// rolling-upgrade compatibility phase.
pub const InternalServiceAuthContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    handler_handle: *anyopaque,
    request: *const HttpRequestView,
    /// Request-scoped host executor. It must not be retained after the call.
    executor: native_abi.IoBorrow,
    out_response_handle: *?*anyopaque,
    out_response: *HttpResponseView,
    out_legacy_accepted: *u8,
};

pub const RouteManifestEntry = extern struct {
    route_handle: *anyopaque,
    method: HttpMethod,
    path: Bytes,
    request_body: RequestBodyMode,
    streaming_response: u8,
};

pub const RouteManifestContext = extern struct {
    abi_version: u32,
    struct_size: u32 = @sizeOf(@This()),
    handler_handle: *anyopaque,
    out_entries: *?[*]const RouteManifestEntry,
    out_len: *usize,
};

pub const HandlerStats = extern struct {
    query_capacity: usize,
    query_in_flight: usize,
    query_peak_in_flight: usize,
    query_rejected_total: u64,
    write_capacity: usize,
    write_in_flight: usize,
    write_peak_in_flight: usize,
    write_rejected_total: u64,
    inference_capacity: usize,
    inference_in_flight: usize,
    inference_peak_in_flight: usize,
    inference_rejected_total: u64,
    query_body_capacity: usize,
    query_body_in_flight: usize,
    query_body_peak_in_flight: usize,
    query_body_rejected_total: u64,
};

/// Features exposed by the independently code-generated API-kernel archive.
/// Consumers must test a capability before using its corresponding optional
/// portion of the function table.
pub const Capability = struct {
    pub const core: u64 = 1 << 0;
    pub const route_manifest: u64 = 1 << 3;
    pub const inference_admission_stats: u64 = 1 << 4;
    pub const internal_service_ingress: u64 = 1 << 5;
    pub const lake_stream_owner: u64 = 1 << 6;
    pub const context_statement: u64 = 1 << 7;
    pub const generated_dag_publication: u64 = 1 << 8;
    pub const pgwire_stats: u64 = 1 << 9;
    pub const agent_job_group: u64 = 1 << 10;
};

/// Resume from the metadata manifest, or supply a routed preview for admission.
pub const GeneratedDagPublicationInput = struct {
    allocator: std.mem.Allocator,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    table: []const u8,
    transaction: [16]u8,
    upload: @import("antfly_local_sources").storage_db_artifact_publication_transport.DagCustody,
    standby_journal: bool = false,
    source_seal: @import("distributed_txn.zig").GeneratedDagSourceSeal,
    source: ?@import("antfly_local_sources").metadata_catalog_route_contract.CatalogRouteFence = null,
    authorities: ?[]const @import("distributed_txn.zig").ExternalPreparation.GeneratedAuthority = null,
    source_binding_digest: ?[32]u8 = null,
};

pub const CatalogRecoveryInput = @import("catalog_recovery.zig").Task;

/// A bound Cypher or SQL context request run as its sealed principal.
pub const ContextStatementInput = struct {
    allocator: std.mem.Allocator,
    owner_table_id: u64,
    source_table_id: u64,
    source_table: []const u8,
    limit: u32,
    request: []const u8,
};

/// The issuer attests each primary image and supplies any separately
/// authorized generated inputs. All slices use the caller's allocator.
pub const ContextStatementMember = struct {
    key: []const u8,
    source_digest: [32]u8,
    statement_artifact_inputs_json: ?[]const u8 = null,
};

/// Both slices use the request allocator. Membership alone cannot prove
/// which tables or graph contributed to an empty or filtered selection.
pub const ContextStatementPage = struct {
    members: []const ContextStatementMember,
    audience: []const u8,
};

pub const ContextStatementOutput = struct {
    result: ContextStatementPage = .{ .members = &.{}, .audience = "" },
};

/// The sole discovery point for the API-kernel ABI. Keeping the table itself
/// append-only lets a caller validate the fixed prefix it understands while a
/// newer archive appends optional operations.
pub const FunctionTable = extern struct {
    abi_version: u32,
    struct_size: u32,
    capabilities: u64,

    create: *const fn (*const CreateContext) callconv(.c) Status,
    destroy: *const fn (*anyopaque) callconv(.c) void,
    request_stats: *const fn (*const CallContext) callconv(.c) Status,
    query_admission_stats: *const fn (*const CallContext) callconv(.c) Status,
    write_admission_stats: *const fn (*const CallContext) callconv(.c) Status,
    set_provider: *const fn (*const CallContext) callconv(.c) Status,
    set_ha_executor: *const fn (*const CallContext) callconv(.c) Status,
    attach_runtime_restore_store: *const fn (*const CallContext) callconv(.c) Status,
    attach_replicated_restore_store: *const fn (u32, *anyopaque, *const anyopaque) callconv(.c) Status,
    resume_restore_jobs: *const fn (*const CallContext) callconv(.c) Status,
    poll_restore_jobs: *const fn (*const CallContext) callconv(.c) Status,
    prepare_restore_leadership: *const fn (*const CallContext) callconv(.c) Status,
    run_catalog_recovery: *const fn (*const CallContext) callconv(.c) Status,
    schedule_session_maintenance: *const fn (*const CallContext) callconv(.c) Status,
    storage_maintenance_active: *const fn (*const CallContext) callconv(.c) Status,
    check_ready: *const fn (*const CallContext) callconv(.c) Status,
    authorize_inference: *const fn (*const AuthorizeInferenceContext) callconv(.c) Status,
    handler_create: *const fn (*const HandlerCreateContext) callconv(.c) Status,
    handler_init: *const fn (*const CallContext) callconv(.c) Status,
    handler_stats: *const fn (*const CallContext) callconv(.c) Status,
    handler_route_manifest: *const fn (*const RouteManifestContext) callconv(.c) Status,
    handler_handle_http: *const fn (*const HttpHandleContext) callconv(.c) Status,
    handler_destroy_http_response: *const fn (*anyopaque) callconv(.c) void,
    handler_destroy: *const fn (*anyopaque) callconv(.c) void,
    inference_admission_stats: *const fn (*const CallContext) callconv(.c) Status,
    handler_authorize_internal_service: *const fn (*const InternalServiceAuthContext) callconv(.c) Status,
    query_population_job: *const fn (*const CallContext) callconv(.c) Status,
    authorize_sql_lock: *const fn (*const CallContext) callconv(.c) Status,
    drain_sql_connections: *const fn (*const CallContext) callconv(.c) Status,
    lake_stream_owner_options: *const fn (*const CallContext) callconv(.c) Status,
    context_statement: *const fn (*const CallContext) callconv(.c) Status,
    generated_dag_publication: *const fn (*const CallContext) callconv(.c) Status,
    pgwire_stats: *const fn (*const CallContext) callconv(.c) Status,
    attach_agent_job_group: *const fn (*const CallContext) callconv(.c) Status,
};

pub fn validContext(comptime T: type, version: u32, struct_size: u32) bool {
    return version == abi_version and struct_size == @sizeOf(T);
}

pub fn validFunctionTable(table: *const FunctionTable, required_capabilities: u64) bool {
    const required_size = requiredFunctionTableSize(required_capabilities) orelse return false;
    return table.abi_version == abi_version and
        table.struct_size >= required_size and
        table.capabilities & required_capabilities == required_capabilities;
}

fn functionTableFieldEnd(comptime field_name: []const u8) u32 {
    return @intCast(@offsetOf(FunctionTable, field_name) + @sizeOf(@FieldType(FunctionTable, field_name)));
}

pub fn requiredFunctionTableSize(required_capabilities: u64) ?u32 {
    const known = Capability.core |
        Capability.route_manifest |
        Capability.inference_admission_stats |
        Capability.internal_service_ingress | Capability.lake_stream_owner |
        Capability.context_statement | Capability.generated_dag_publication | Capability.pgwire_stats | Capability.agent_job_group;
    if (required_capabilities & ~known != 0) return null;
    var required = functionTableFieldEnd("capabilities");
    if (required_capabilities & Capability.core != 0)
        required = @max(required, functionTableFieldEnd("drain_sql_connections"));
    if (required_capabilities & Capability.route_manifest != 0)
        required = @max(required, functionTableFieldEnd("handler_route_manifest"));
    if (required_capabilities & Capability.inference_admission_stats != 0)
        required = @max(required, functionTableFieldEnd("inference_admission_stats"));
    if (required_capabilities & Capability.internal_service_ingress != 0)
        required = @max(required, functionTableFieldEnd("handler_authorize_internal_service"));
    if (required_capabilities & Capability.lake_stream_owner != 0)
        required = @max(required, functionTableFieldEnd("lake_stream_owner_options"));
    if (required_capabilities & Capability.context_statement != 0)
        required = @max(required, functionTableFieldEnd("context_statement"));
    if (required_capabilities & Capability.generated_dag_publication != 0)
        required = @max(required, functionTableFieldEnd("generated_dag_publication"));
    if (required_capabilities & Capability.pgwire_stats != 0)
        required = @max(required, functionTableFieldEnd("pgwire_stats"));
    if (required_capabilities & Capability.agent_job_group != 0)
        required = @max(required, functionTableFieldEnd("attach_agent_job_group"));
    return required;
}

test "API kernel control contexts retain C layout" {
    try std.testing.expectEqual(.@"extern", @typeInfo(CreateContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(CallContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(HandlerCreateContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(RouteManifestContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(AuthorizeInferenceContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(InternalServiceAuthContext).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(native_abi.TypeContract).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(memory_abi.Allocator).@"struct".layout);
    try std.testing.expectEqual(.@"extern", @typeInfo(FunctionTable).@"struct".layout);
    try std.testing.expect(@offsetOf(FunctionTable, "inference_admission_stats") > @offsetOf(FunctionTable, "handler_destroy"));
    try std.testing.expectEqual(@as(u32, @sizeOf(CreateContext)), (CreateContext{ .abi_version = abi_version, .owner_alloc = undefined, .cfg = undefined, .cfg_contract = .of(void), .source = undefined, .source_contract = .of(void), .table_reads = undefined, .table_reads_contract = .of(void), .table_writes = undefined, .table_writes_contract = .of(void), .out_handle = undefined, .out_request_alloc = undefined }).struct_size);
}

test "API kernel ABI rejects mismatched context and function-table prefixes" {
    try std.testing.expect(validContext(CallContext, abi_version, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, abi_version - 1, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 29, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 30, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 31, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 32, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 33, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 34, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, 35, @sizeOf(CallContext)));
    try std.testing.expect(!validContext(CallContext, abi_version, @sizeOf(CallContext) - 1));

    var table: FunctionTable = undefined;
    table.abi_version = abi_version;
    table.struct_size = @sizeOf(FunctionTable);
    table.capabilities = Capability.core;
    try std.testing.expect(validFunctionTable(&table, Capability.core));
    table.abi_version = abi_version - 1; // API35 lacks the fixed native maintenance callback.
    try std.testing.expect(!validFunctionTable(&table, Capability.core));
    table.abi_version = abi_version;
    table.struct_size = functionTableFieldEnd("authorize_sql_lock");
    try std.testing.expect(!validFunctionTable(&table, Capability.core));
    table.struct_size = @sizeOf(FunctionTable);
    try std.testing.expect(!validFunctionTable(&table, Capability.route_manifest));
    try std.testing.expect(!validFunctionTable(&table, Capability.inference_admission_stats));
    try std.testing.expect(!validFunctionTable(&table, Capability.internal_service_ingress));
    table.struct_size = requiredFunctionTableSize(Capability.core).? - 1;
    try std.testing.expect(!validFunctionTable(&table, Capability.core));
    table.struct_size = requiredFunctionTableSize(Capability.core).?;
    try std.testing.expect(validFunctionTable(&table, Capability.core));
    try std.testing.expect(!validFunctionTable(&table, 1 << 63));
    table.capabilities |= Capability.pgwire_stats;
    try std.testing.expect(!validFunctionTable(&table, Capability.pgwire_stats));
    table.struct_size = functionTableFieldEnd("pgwire_stats");
    try std.testing.expect(validFunctionTable(&table, Capability.pgwire_stats));
    table.capabilities |= Capability.agent_job_group;
    try std.testing.expect(!validFunctionTable(&table, Capability.agent_job_group));
    table.struct_size = functionTableFieldEnd("attach_agent_job_group");
    try std.testing.expect(validFunctionTable(&table, Capability.agent_job_group));
}

test "API imported runtime capability struct retains versioned C layout" {
    try std.testing.expectEqual(.@"extern", @typeInfo(RuntimeIoBorrows).@"struct".layout);
    try std.testing.expect(validContext(RuntimeIoBorrows, abi_version, @sizeOf(RuntimeIoBorrows)));
    try std.testing.expect(!validContext(RuntimeIoBorrows, abi_version - 1, @sizeOf(RuntimeIoBorrows)));
    try std.testing.expect(!validContext(RuntimeIoBorrows, abi_version, @sizeOf(RuntimeIoBorrows) - 1));
}
