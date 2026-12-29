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

// GET /connections — configured external connections.
//
// Enumerates configured inference providers, external IO endpoints, and CDC
// sources from the public node-config `connections` map. With the "models"
// expansion each inference provider's list-models API is queried live;
// per-connection failures degrade to status "error" without failing the
// response.

const std = @import("std");
const httpx = @import("httpx");
const objectstore = @import("objectstore");
const platform_time = @import("antfly_platform").time;
const platform_sync = @import("antfly_platform").sync;
const common_config = @import("antfly_local_sources").common_config;
const common_secrets = @import("antfly_local_sources").common_secrets;
const metadata_api = @import("../metadata/api.zig");
const aws = @import("antfly_credentials").aws;
const list_models = @import("antfly_inference_list_models");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const inference_connection_abi = @import("antfly_local_sources").inference_connection_abi;
const runtime_http_abi = @import("antfly_runtime_abi").http_abi;
const runtime_memory_abi = @import("runtime_memory_abi");
const backups_api = @import("backups.zig");

const Allocator = std.mem.Allocator;
const RequestContext = @import("antfly_inference_execution_context").RequestContext;

pub const ConnectionKind = enum {
    inference,
    web_search,
    external_io,
    cdc,
};

pub const ConnectionStatus = enum {
    connected,
    @"error",
    configured,
    unsupported,
};

pub const ConfiguredModelType = enum {
    embedder,
    generator,
    reranker,
    chunker,
};

pub const ConnectedModel = struct {
    name: []const u8,
    display_name: ?[]const u8 = null,
    dimensions: ?u32 = null,
    configured: ?bool = null,
    capabilities: ?[]const []const u8 = null,
    inputs: ?[]const []const u8 = null,
    /// Canonical public gateway identity, independent of physical transport.
    id: ?[]const u8 = null,
    availability: []const u8 = "unknown",
    freshness: []const u8 = "cached",
};

pub const InferenceConnection = struct {
    provider: list_models.ProviderTag,
    url: ?[]const u8 = null,
    region: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    location: ?[]const u8 = null,
    names: []const []const u8 = &.{},
    configured_model_types: []const []const u8 = &.{},
    models: ?std.json.ArrayHashMap([]const ConnectedModel) = null,
};

pub const WebSearchConnection = struct {
    service: ?[]const u8 = null,
    max_results: ?u32 = null,
    timeout_ms: ?u32 = null,
    safe_search: ?bool = null,
    language: ?[]const u8 = null,
    region: ?[]const u8 = null,
    include_content: ?bool = null,
    include_highlights: ?bool = null,
    endpoint: ?[]const u8 = null,
    project_id: ?[]const u8 = null,
    location: ?[]const u8 = null,
    data_store: ?[]const u8 = null,
    serving_config: ?[]const u8 = null,
    include_domains: []const []const u8 = &.{},
    exclude_domains: []const []const u8 = &.{},
    configured: ?bool = null,
};

pub const ExternalIoProtocol = enum {
    s3,
    gcs,
    azure_blob,
    filesystem,
    http,
};

pub const ExternalIoConnection = struct {
    protocol: ExternalIoProtocol,
    endpoint: ?[]const u8 = null,
    buckets: []const []const u8 = &.{},
    prefix: ?[]const u8 = null,
    hosts: []const []const u8 = &.{},
};

pub const CdcConnection = struct {
    provider: []const u8,
    table_name: []const u8,
    source_ordinal: u32,
    external_table: ?[]const u8 = null,
    slot_name: ?[]const u8 = null,
    publication_name: ?[]const u8 = null,
    phase: ?[]const u8 = null,
    lag_records: ?u64 = null,
    lag_millis: ?u64 = null,
    last_success_at_ms: ?u64 = null,
    last_change_applied_at_ms: ?u64 = null,
    updated_at_ms: ?u64 = null,
};

pub const Connection = struct {
    id: []const u8,
    name: []const u8,
    display_name: ?[]const u8 = null,
    provider: ?[]const u8 = null,
    kind: ConnectionKind,
    status: ConnectionStatus,
    @"error": ?[]const u8 = null,
    capabilities: []const []const u8 = &.{},
    sources: []const []const u8 = &.{},
    inference: ?InferenceConnection = null,
    web_search: ?WebSearchConnection = null,
    external_io: ?ExternalIoConnection = null,
    cdc: ?CdcConnection = null,
};

pub const ConnectionsResponse = struct {
    connections: []const Connection = &.{},
};

pub const InvokeResult = struct {
    status: u16,
    body: []u8,
    retry_after: ?[]u8 = null,
    content_type: ?[]u8 = null,

    pub fn deinit(self: *InvokeResult, alloc: Allocator) void {
        alloc.free(self.body);
        if (self.retry_after) |value| alloc.free(value);
        if (self.content_type) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const inference_retry_after_seconds = "1";
pub const inference_invoke_timeout_ms: u64 = 120_000;

/// Stable public payload for caller-side inference admission failures. Keep
/// this synchronized with TransientCapacityError in the inference API spec.
pub const InferenceAdmissionFailure = struct {
    @"error": []const u8 = "SERVICE_UNAVAILABLE",
    message: []const u8 = "inference capacity exhausted",
    reason: []const u8 = "inference_admission",
    retryable: bool = true,
    retry_after_ms: u32 = 1000,
};

pub fn inferenceAdmissionFailure() InferenceAdmissionFailure {
    return .{};
}

/// The same public retry envelope for model execution admission failures.
pub fn generationCapacityFailure() InferenceAdmissionFailure {
    return .{
        .@"error" = "GenerationCapacityUnavailable",
        .message = "inference capacity temporarily unavailable",
        .reason = "inference_capacity",
    };
}

pub const InferenceAdmissionOwner = enum {
    caller,
    target,
};

/// ABI-stable in-process transport for the runtime-reserved local-inference
/// connection. The destination owns admission and no public listener
/// connection is consumed.
pub const LocalInferenceConnectionTarget = inference_connection_abi.Target;

const RemoteInferenceConnection = struct {
    bind_origin: bool = false,
    attribution: ?common_config.Config.InferenceConnectionConfig.InferenceAttribution = null,
    tls_ca_file: ?[]const u8 = null,
    allow_private_ips: ?bool = null,
    headers: std.StringArrayHashMapUnmanaged([]u8) = .empty,
    url: []const u8,
    api_key: ?[]const u8,
    preserve_api_path: bool = false,
    credential_env: ?[:0]const u8 = null,
    capability_token: ?[]const u8 = null,
    capability_revision: ?[]const u8 = null,
};

const ResolvedInferenceConnection = union(enum) {
    local: LocalInferenceConnectionTarget,
    remote: RemoteInferenceConnection,
};

/// Resolve the forwarding target before reading the request body. Only the
/// reserved local-inference connection delegates admission to its destination
/// route. Configured connections are caller-admitted; a URL is transport data,
/// not a trustworthy process-identity signal.
pub fn inferenceConnectionAdmissionOwner(
    node_config: ?*const common_config.Config,
    local_target: ?LocalInferenceConnectionTarget,
    connection_id: []const u8,
    operation: []const u8,
) !InferenceAdmissionOwner {
    return switch (try resolveInferenceConnection(node_config, local_target, connection_id, operation)) {
        .local => .target,
        .remote => .caller,
    };
}

pub fn invokeInferenceConnection(
    alloc: Allocator,
    http: ?*httpx.Client,
    node_config: ?*const common_config.Config,
    local_target: ?LocalInferenceConnectionTarget,
    secret_store: ?*common_secrets.FileStore,
    connection_id: []const u8,
    operation: []const u8,
    body: []const u8,
    cancellation: ?httpx.CancellationToken,
    deadline_ns: u64,
    stream: runtime_http_abi.StreamSink,
) !InvokeResult {
    return invokeInferenceConnectionWithMethod(alloc, http, node_config, local_target, secret_store, connection_id, operation, body, cancellation, deadline_ns, stream, .post);
}

/// Request transport metadata is separate from operation identity and JSON.
pub const InvocationRequest = struct {
    attribution_principal: ?[]const u8 = null,
    attribution_scope: ?common_config.InferenceAttributionScope = null,
    request_id: ?[]const u8 = null,
    shared_attempt_sequence: ?*std.atomic.Value(u32) = null,
    backend_model: ?[]const u8 = null,
    stream_observation: ?*const @import("antfly_local_sources").common_inference_tasks.Observation = null,
    attempt_observer: ?httpx.AttemptObserver = null,
    content_type: []const u8 = "application/json",
    query: ?[]const u8 = null,
    body_source: runtime_http_abi.RequestBodySource = .{},
    document_store: @import("antfly_runtime_abi").document_abi.View = .{},
    /// Freeable, invocation-owned transport memory, distinct from request arenas.
    document_allocator: ?Allocator = null,
};

pub fn invokeInferenceConnectionWithMethod(
    alloc: Allocator,
    http: ?*httpx.Client,
    node_config: ?*const common_config.Config,
    local_target: ?LocalInferenceConnectionTarget,
    secret_store: ?*common_secrets.FileStore,
    connection_id: []const u8,
    operation: []const u8,
    body: []const u8,
    cancellation: ?httpx.CancellationToken,
    deadline_ns: u64,
    stream: runtime_http_abi.StreamSink,
    method: runtime_http_abi.HttpMethod,
) !InvokeResult {
    return invokeInferenceConnectionWithRequest(alloc, http, node_config, local_target, secret_store, connection_id, operation, body, cancellation, deadline_ns, stream, method, .{});
}

pub fn invokeInferenceConnectionWithRequest(
    alloc: Allocator,
    http: ?*httpx.Client,
    node_config: ?*const common_config.Config,
    local_target: ?LocalInferenceConnectionTarget,
    secret_store: ?*common_secrets.FileStore,
    connection_id: []const u8,
    operation: []const u8,
    body: []const u8,
    cancellation: ?httpx.CancellationToken,
    deadline_ns: u64,
    stream: runtime_http_abi.StreamSink,
    method: runtime_http_abi.HttpMethod,
    request: InvocationRequest,
) !InvokeResult {
    const resolved = try resolveInferenceConnection(node_config, local_target, connection_id, operation);
    const durable_remote = request.document_store.configured() and resolved == .remote;
    if (durable_remote and (method != .post or (!std.mem.eql(u8, operation, "read") and !std.mem.eql(u8, operation, "extract")) or request.body_source.read != null or request.query != null)) return error.UnsupportedInferenceFeature;
    if (resolved == .local) {
        const target = resolved.local;
        if (!target.valid(inference_connection_abi.Capability.streaming_response))
            return error.UnsupportedVersion;
        var abi_alloc = runtime_memory_abi.Allocator.fromStd(&alloc);
        var response: inference_connection_abi.InvokeResponse = .{};
        var cancellation_token = cancellation;
        const cancellation_view: runtime_http_abi.CancellationView = if (cancellation_token) |*token| .{
            .context = token,
            .is_cancelled = struct {
                fn isCancelled(raw: ?*const anyopaque) callconv(.c) u8 {
                    const source: *const httpx.CancellationToken = @ptrCast(@alignCast(raw orelse return 0));
                    return @intFromBool(source.isCancelled());
                }
            }.isCancelled,
        } else .{};
        if (request.attempt_observer) |hook| if (hook.delivery) |callback| callback.before_send(callback.context);
        const status = target.invoke(&.{
            .abi_version = inference_connection_abi.abi_version,
            .target_context = target.context,
            .allocator = &abi_alloc,
            .operation = runtime_http_abi.Bytes.init(operation),
            .body = runtime_http_abi.Bytes.init(body),
            .cancellation = cancellation_view,
            .deadline_ns = deadline_ns,
            .stream = stream,
            .out_response = &response,
            .method = method,
            .query = .init(request.query),
            .content_type = .init(request.content_type),
            .body_source = request.body_source,
            .document_store = request.document_store,
        });
        if (!status.isOk()) {
            response.deinit(&abi_alloc);
            return inference_connection_abi.errorFromStatus(status);
        }
        if (!response.valid()) {
            response.deinit(&abi_alloc);
            return error.RuntimeBoundaryFailure;
        }
        const result: InvokeResult = .{
            .status = response.status,
            .body = response.body.slice(),
            .retry_after = if (response.retry_after.present != 0) response.retry_after.bytes.slice() else null,
            .content_type = if (response.content_type.present != 0) response.content_type.bytes.slice() else null,
        };
        response = .{};
        return result;
    }

    const remote = resolved.remote;
    const raw_url = remote.url;
    const base_client = http orelse return error.InferenceTransportUnavailable;
    var scoped_client: ?httpx.Client = null;
    defer if (scoped_client) |*client| client.deinit();
    if (remote.bind_origin) {
        var config = base_client.config;
        config.tls_ca_file = remote.tls_ca_file;
        config.address_filter = common_config.inferenceAddressFilter(remote.allow_private_ips) orelse config.address_filter;
        config.verify_ssl = true;
        config.request_origin = httpx.Uri.parse(raw_url) catch return error.InvalidConnectionURL;
        config.cookies_enabled = false;
        scoped_client = httpx.Client.initWithConfig(alloc, base_client.io, config);
    }
    const provider_http = if (scoped_client) |*client| client else base_client;
    var attempts: ?@import("antfly_local_sources").common_inference_tasks.ProviderAttempts = if (request.request_id) |id| .{
        .request_id = id,
        .shared_sequence = request.shared_attempt_sequence,
        .connection = connection_id,
        .task = operation,
        .model = request.backend_model orelse "",
        .stream_observation = request.stream_observation,
        .billing_principal = if (remote.attribution != null) request.attribution_principal else null,
        .billing_scope = common_config.InferenceAttributionIdentity.billingScope(common_config.authenticatedInferenceAttribution(remote.attribution, request.attribution_principal, request.attribution_scope)),
    } else null;
    const attempt_results = if (attempts) |*tracker| tracker.observer() else null;
    const base = std.mem.trimEnd(u8, raw_url, "/");
    const prefix = try inferenceApiBaseAlloc(alloc, remote);
    defer alloc.free(prefix);
    const routed_operation = if (durable_remote) try std.fmt.allocPrint(alloc, "{s}/execute", .{operation}) else try alloc.dupe(u8, operation);
    defer alloc.free(routed_operation);
    const operation_url = if (std.mem.startsWith(u8, operation, "ml/")) try std.fmt.allocPrint(alloc, "{s}/ml/v1/{s}", .{ std.mem.trimEnd(u8, base[0 .. base.len - (if (std.mem.endsWith(u8, base, "/ai/v1")) @as(usize, 6) else 0)], "/"), operation[3..] }) else try std.fmt.allocPrint(alloc, "{s}/{s}", .{ prefix, routed_operation });
    defer alloc.free(operation_url);
    const url = if (request.query) |query| try std.fmt.allocPrint(alloc, "{s}?{s}", .{ operation_url, query }) else try alloc.dupe(u8, operation_url);
    defer alloc.free(url);

    const resolved_key = if (remote.credential_env) |name| key: {
        var source = try common_secrets.SecretValue.initConfigOrEnv(alloc, remote.api_key, name);
        defer source.deinit(alloc);
        break :key try source.resolveOwned(alloc, secret_store);
    } else try resolveInferenceApiKey(alloc, secret_store, remote.api_key);
    defer if (resolved_key) |key| alloc.free(key);
    const auth = if (resolved_key) |key| try std.fmt.allocPrint(alloc, "Bearer {s}", .{key}) else null;
    defer if (auth) |value| alloc.free(value);
    const timeout_ms = try remainingInferenceInvocationMs(deadline_ns, platform_time.monotonicNs());
    const timeout_header = try std.fmt.allocPrint(alloc, "{d}", .{timeout_ms});
    defer alloc.free(timeout_header);
    var header_buffer: [8 + common_config.max_inference_connection_headers][2][]const u8 = undefined;
    header_buffer[0] = .{ "Content-Type", request.content_type };
    header_buffer[1] = .{ "X-Antfly-Inference-Attempts-Remaining", "1" };
    header_buffer[2] = .{ "X-Antfly-Inference-Timeout-Ms", timeout_header };
    var header_count: usize = 3;
    if (auth) |value| {
        header_buffer[header_count] = .{ "Authorization", value };
        header_count += 1;
    }
    if (remote.capability_token) |value| {
        header_buffer[header_count] = .{ "X-Antfly-Capability-Token", value };
        header_count += 1;
    }
    if (remote.capability_revision) |value| {
        header_buffer[header_count] = .{ "X-Antfly-Capability-Revision", value };
        header_count += 1;
    }
    const protocol = @import("antfly_readers").document_stream;
    var token_budget_header: ?[]u8 = null;
    defer if (token_budget_header) |value| alloc.free(value);
    var routing_request: ?std.json.Parsed(std.json.Value) = null;
    defer if (routing_request) |*parsed| parsed.deinit();
    if (durable_remote) {
        header_buffer[0][1] = protocol.content_type;
        routing_request = try std.json.parseFromSlice(std.json.Value, alloc, body, .{ .duplicate_field_behavior = .@"error" });
        if (routing_request.?.value != .object) return error.InvalidInferenceRequest;
        const model = routing_request.?.value.object.get("model") orelse return error.InvalidInferenceRequest;
        if (model != .string or model.string.len == 0 or model.string.len > 2048) return error.InvalidInferenceRequest;
        header_buffer[header_count] = .{ "X-Antfly-Document-Model", model.string };
        header_count += 1;
        const transport_allocator = request.document_allocator orelse alloc;
        var scope_client = try @import("antfly_readers").document_rpc.Client.initBound(transport_allocator, request.document_store, http.?.io);
        defer scope_client.deinit();
        var scope_arena = std.heap.ArenaAllocator.init(transport_allocator);
        defer scope_arena.deinit();
        const record = try scope_client.store().loadAt(scope_arena.allocator(), scope_client.id, scope_client.owner, platform_time.realtimeNs() / std.time.ns_per_ms);
        token_budget_header = try std.fmt.allocPrint(alloc, "{d}", .{record.limits.tokens - record.used.tokens});
        header_buffer[header_count] = .{ "X-Antfly-Document-Token-Budget", token_budget_header.? };
        header_count += 1;
    }
    var header_arena = std.heap.ArenaAllocator.init(alloc);
    defer header_arena.deinit();
    const custom_headers = try common_config.resolveInferenceHeadersForIdentity(header_arena.allocator(), secret_store, remote.headers, remote.attribution, common_config.authenticatedInferenceAttribution(remote.attribution, request.attribution_principal, request.attribution_scope));
    @memcpy(header_buffer[header_count..][0..custom_headers.len], custom_headers);
    header_count += custom_headers.len;
    const headers = header_buffer[0..header_count];
    if (durable_remote) {
        var transport = try protocol.Owner.init(request.document_allocator orelse alloc, provider_http.io, request.document_store, body);
        defer transport.deinit();
        const failures = @import("antfly_readers").document_failure;
        var response = provider_http.requestToWriter(.POST, url, .{
            .headers = headers,
            .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
            .response_reserve_ms = if (std.mem.eql(u8, operation, "read")) 2000 else 0,
            .attempt_observer = request.attempt_observer,
            .attempt_result_observer = attempt_results,
            .body_stream = transport.upload.stream(),
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        }, &transport, null, null) catch |err| return failures.readTransportError(err);
        defer response.deinit();
        if (failures.isRequestTimeoutStatus(transport.status) or transport.capacityRefused(null)) {
            const response_body = try alloc.dupe(u8, transport.refusal_body.items);
            errdefer alloc.free(response_body);
            return .{ .status = transport.status, .body = response_body, .retry_after = if (response.header("Retry-After")) |value| try alloc.dupe(u8, value) else null };
        }
        const final = transport.final orelse return error.InferenceTransportUnavailable;
        if (!transport.parser.complete()) return error.InvalidDocumentCheckpoint;
        const response_body = try alloc.dupe(u8, final.body());
        errdefer alloc.free(response_body);
        return .{ .status = @intCast(final.header.code), .body = response_body, .content_type = try alloc.dupe(u8, "application/json") };
    }
    if (stream.start != null and stream.write != null and stream.close != null) {
        var writer = @import("antfly_local_sources").common_inference_tasks.StreamWriter{ .sink = stream };
        var response = try provider_http.requestToWriter(switch (method) {
            .get => .GET,
            .post => .POST,
            .put => .PUT,
            .delete => .DELETE,
            .patch => .PATCH,
        }, url, .{
            .headers = headers,
            .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
            .response_reserve_ms = if (std.mem.eql(u8, operation, "read")) 2000 else 0,
            .attempt_observer = request.attempt_observer,
            .attempt_result_observer = attempt_results,
            .borrowed_body = if (request.body_source.read == null) body else null,
            .body_stream = if (request.body_source.read != null) .{ .context = @constCast(&request.body_source), .read = readInvocationBody } else null,
            .timeout_ms = timeout_ms,
            .cancellation = cancellation,
            .max_retries = 0,
            .follow_redirects = false,
            .cookies_enabled = false,
        }, &writer, null, null);
        defer response.deinit();
        try writer.close();
        return .{ .status = response.status.code, .body = try alloc.dupe(u8, "") };
    }
    var response = try provider_http.request(switch (method) {
        .get => .GET,
        .post => .POST,
        .put => .PUT,
        .delete => .DELETE,
        .patch => .PATCH,
    }, url, .{
        .headers = headers,
        .remaining_timeout_header = "X-Antfly-Inference-Timeout-Ms",
        .response_reserve_ms = if (std.mem.eql(u8, operation, "read")) 2000 else 0,
        .attempt_observer = request.attempt_observer,
        .attempt_result_observer = attempt_results,
        .body = body,
        .timeout_ms = timeout_ms,
        .cancellation = cancellation,
        .max_retries = 0,
        .follow_redirects = false,
        .cookies_enabled = false,
    });
    defer response.deinit();
    const response_body = try alloc.dupe(u8, response.body orelse "");
    errdefer alloc.free(response_body);
    const retry_after = if (response.header("Retry-After")) |value|
        try alloc.dupe(u8, value)
    else
        null;
    errdefer if (retry_after) |value| alloc.free(value);
    const content_type = if (response.contentType()) |value|
        try alloc.dupe(u8, value)
    else
        null;
    return .{
        .status = response.status.code,
        .body = response_body,
        .retry_after = retry_after,
        .content_type = content_type,
    };
}

fn readInvocationBody(raw: *anyopaque, dest: []u8) !usize {
    const source: *const runtime_http_abi.RequestBodySource = @ptrCast(@alignCast(raw));
    var count: usize = 0;
    switch (source.read.?(source.context, dest.ptr, dest.len, &count)) {
        .ok => {},
        .canceled => return error.Canceled,
        .timeout => return error.Timeout,
        .body_too_large => return error.BodyTooLarge,
        .body_capacity_exceeded => return error.BodyCapacityExceeded,
        .body_buffer_allocation_failed => return error.BodyBufferAllocationFailed,
        .end_of_stream => return 0,
        .failed => return error.BodyReadFailed,
    }
    if (count > dest.len) return error.BodyReadFailed;
    return count;
}

pub fn inferenceInvocationDeadlineNs() u64 {
    return platform_time.monotonicNs() +| inference_invoke_timeout_ms * std.time.ns_per_ms;
}

pub fn remainingInferenceInvocationMs(deadline_ns: u64, now_ns: u64) !u64 {
    if (deadline_ns == 0) return inference_invoke_timeout_ms;
    if (now_ns >= deadline_ns) return error.Timeout;
    const remaining_ns = deadline_ns - now_ns;
    return @max(@as(u64, 1), (remaining_ns - 1) / std.time.ns_per_ms + 1);
}

fn resolveInferenceConnection(
    node_config: ?*const common_config.Config,
    local_target: ?LocalInferenceConnectionTarget,
    connection_id: []const u8,
    operation: []const u8,
) !ResolvedInferenceConnection {
    const required_capability = inferenceCapability(operation) orelse return error.UnsupportedInferenceOperation;
    if (std.mem.eql(u8, connection_id, common_config.local_inference_connection_id)) {
        return .{ .local = local_target orelse return error.ConnectionNotFound };
    }

    const config = node_config orelse return error.ConnectionNotFound;
    if (std.mem.startsWith(u8, connection_id, "generators/")) {
        if (!std.mem.eql(u8, operation, "read")) return error.UnsupportedInferenceOperation;
        const cfg = config.registry.getGeneratorConfig(connection_id["generators/".len..]) catch return error.ConnectionNotFound;
        if (cfg.provider != .antfly) return error.ProviderNotAntflyCompatible;
        const uses_default = cfg.url.len == 0;
        if (uses_default) if (local_target) |target| return .{ .local = target };
        const url = if (uses_default) config.inference.api_url orelse return error.ConnectionURLMissing else cfg.url;
        if (!common_config.validInferenceURL(url)) return error.InvalidConnectionURL;
        return .{ .remote = .{
            .url = url,
            .api_key = cfg.api_key orelse (if (uses_default) config.inference.api_key else null),
            .preserve_api_path = !uses_default,
            .credential_env = "ANTFLY_INFERENCE_API_KEY",
        } };
    }
    inline for (.{ "readers", "transcribers" }) |family| {
        const prefix = family ++ "/";
        if (std.mem.startsWith(u8, connection_id, prefix)) {
            if (comptime std.mem.eql(u8, family, "readers")) {
                if (!std.mem.eql(u8, operation, "read")) return error.UnsupportedInferenceOperation;
            }
            const cfg = @field(config, family).getConfig(connection_id[prefix.len..]) catch return error.ConnectionNotFound;
            if (cfg.provider != .antfly) return error.ProviderNotAntflyCompatible;
            // Only the process-local target delegates admission. Explicit
            // provider endpoints retain their own credential and mount scope.
            const uses_default = cfg.resolvedUrl() == null;
            if (uses_default) if (local_target) |target| return .{ .local = target };
            const url = cfg.resolvedUrl() orelse config.inference.api_url orelse return error.ConnectionURLMissing;
            if (!common_config.validInferenceURL(url)) return error.InvalidConnectionURL;
            return .{ .remote = .{
                .url = url,
                .api_key = cfg.bearer_token orelse cfg.api_key orelse (if (uses_default) config.inference.api_key else null),
                .preserve_api_path = !uses_default,
                .credential_env = if (comptime std.mem.eql(u8, family, "readers")) "ANTFLY_INFERENCE_API_KEY" else null,
                .capability_token = if (comptime std.mem.eql(u8, family, "readers")) cfg.capability_token else null,
                .capability_revision = if (comptime std.mem.eql(u8, family, "readers")) cfg.capability_revision else null,
            } };
        }
    }
    if (std.mem.eql(u8, connection_id, common_config.default_inference_connection_id)) {
        const url = config.inference.api_url orelse return error.ConnectionNotFound;
        if (!common_config.validInferenceURL(url)) return error.InvalidConnectionURL;
        return .{ .remote = .{ .url = url, .api_key = config.inference.api_key } };
    }
    const cfg = try common_config.resolveInferenceConnection(&config.connections, connection_id, required_capability);
    if (!std.mem.eql(u8, cfg.provider, "antfly")) return error.ProviderNotAntflyCompatible;
    const raw_url = cfg.url orelse return error.ConnectionURLMissing;
    if (!common_config.validInferenceURL(raw_url)) return error.InvalidConnectionURL;
    return .{
        .remote = .{
            .url = raw_url,
            .api_key = cfg.api_key,
            .headers = cfg.headers,
            .attribution = cfg.attribution,
            .tls_ca_file = cfg.tls_ca_file,
            .allow_private_ips = cfg.allow_private_ips,
            .bind_origin = true,
            // The reserved connection ID above is the only process-local identity.
            // A configured URL may resolve through aliases, proxies, or a future
            // listener at the same origin, so URL equality must never transfer
            // admission ownership to the target.
        },
    };
}

fn inferenceCapability(operation: []const u8) ?[]const u8 {
    if (std.mem.startsWith(u8, operation, "transcription/sessions")) return "models.transcribe";
    if (std.mem.startsWith(u8, operation, "ml/")) return "models.predict";
    inline for (&.{
        .{ "embed", "models.embed" },
        .{ "embeddings", "models.embed" },
        .{ "chat/completions", "models.generate" },
        .{ "decisions", "models.decide" },
        .{ "generate", "models.generate" },
        .{ "rerank", "models.rerank" },
        .{ "chunk", "models.chunk" },
        .{ "extract", "models.extract" },
        .{ "rewrite", "models.rewrite" },
        .{ "read", "models.read" },
        .{ "dictate", "models.transcribe" },
        .{ "synthesize", "models.synthesize" },
        .{ "predict", "models.predict" },
    }) |mapping| {
        if (std.mem.eql(u8, operation, mapping[0])) return mapping[1];
    }
    return null;
}

// Named transcription URLs are API bases; a configured custom path must not
// acquire another /ai/v1 suffix when sharing the connection transport.
fn inferenceApiBaseAlloc(alloc: Allocator, remote: RemoteInferenceConnection) ![]u8 {
    if (remote.preserve_api_path) return @import("antfly_local_sources").common_inference_gateway.apiBaseAlloc(alloc, remote.url);
    const base = std.mem.trimEnd(u8, remote.url, "/");
    if (std.mem.endsWith(u8, base, "/ai/v1")) return alloc.dupe(u8, base);
    return std.fmt.allocPrint(alloc, "{s}/ai/v1", .{base});
}

fn resolveInferenceApiKey(
    alloc: Allocator,
    secret_store: ?*common_secrets.FileStore,
    raw: ?[]const u8,
) !?[]u8 {
    return if (raw) |value| try common_secrets.resolveReferenceOwned(alloc, secret_store, value) else null;
}

pub const Sources = struct {
    node_config: ?*const common_config.Config = null,
    snapshot: ?*const metadata_api.AdminSnapshot = null,
    antfly_provider: ?managed_embedder.AntflyProvider = null,
    inference_api_url: ?[]const u8 = null,
    inference_api_key: ?[]const u8 = null,
    /// Live secret source used to resolve external-I/O credential references
    /// immediately before a probe.
    secret_store: ?*common_secrets.FileStore = null,
    /// Shared server network authority for bounded discovery fanout and
    /// provider/object-store HTTP transport.
    network_io: ?std.Io = null,
    /// Native filesystem authority for local connection probes and dynamic
    /// credential files. It is never substituted as remote transport.
    filesystem_io: ?std.Io = null,
};

pub const BuildOptions = struct {
    /// One caller-owned lifetime covers cache waits and every model-list job.
    request_context: ?RequestContext = null,
    include_models: bool = false,
    refresh: bool = false,
    cached_err_name: ?[]const u8 = null,
    probe: bool = false,
    timeout_ms: u64 = 5_000,
    max_workers: usize = 8,
    ttl_ns: u64 = 30 * std.time.ns_per_s,
    /// Raw comma-separated kind filter from the `types` query param.
    types_filter: ?[]const u8 = null,
};

/// Short-lived per-connection result cache so dashboards do not hammer
/// provider APIs. Keyed by connection identity; entries are owned by the
/// cache allocator.
pub const Cache = struct {
    const key_lock_count = 64;
    alloc: Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    key_locks: [key_lock_count]std.Io.Mutex = @as([key_lock_count]std.Io.Mutex, @splat(.init)),
    entries: std.StringArrayHashMapUnmanaged(Entry) = .{},

    pub const Entry = struct {
        captured_at_ns: u64,
        ok: bool,
        err_name: []u8 = &.{},
        models: []list_models.ListedModel = &.{},

        pub fn deinitOwned(self: *Entry, alloc: Allocator) void {
            if (self.err_name.len > 0) alloc.free(self.err_name);
            for (self.models) |*model| model.deinit(alloc);
            if (self.models.len > 0) alloc.free(self.models);
            self.* = undefined;
        }
    };

    pub fn init(alloc: Allocator) Cache {
        return .{ .alloc = alloc };
    }

    fn lock(self: *Cache) void {
        platform_sync.lockYielding(&self.mutex);
    }

    fn unlock(self: *Cache) void {
        self.mutex.unlock();
    }

    fn keyLock(self: *Cache, key: []const u8) *std.Io.Mutex {
        return &self.key_locks[std.hash.Wyhash.hash(0, key) % key_lock_count];
    }

    pub fn deinit(self: *Cache) void {
        var it = self.entries.iterator();
        while (it.next()) |entry| {
            self.alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinitOwned(self.alloc);
        }
        self.entries.deinit(self.alloc);
        self.* = undefined;
    }

    /// Deep-copy a fresh entry into `arena`. Returns null on miss or expiry.
    fn lookupCopy(self: *Cache, arena: Allocator, key: []const u8, now_ns: u64, ttl_ns: u64) !?Entry {
        self.lock();
        defer self.unlock();
        const entry = self.entries.get(key) orelse return null;
        if (now_ns -| entry.captured_at_ns > ttl_ns) return null;
        return try copyEntry(arena, entry);
    }

    fn store(self: *Cache, key: []const u8, entry: Entry) !void {
        self.lock();
        defer self.unlock();
        var owned = try copyEntry(self.alloc, entry);
        errdefer owned.deinitOwned(self.alloc);
        if (self.entries.getPtr(key)) |existing| {
            existing.deinitOwned(self.alloc);
            existing.* = owned;
            return;
        }
        // Duplicate the key before mutating the map. `getOrPut` inserts the
        // caller-owned key immediately, which would leave a dangling key and
        // uninitialized value if the subsequent duplication failed.
        const owned_key = try self.alloc.dupe(u8, key);
        errdefer self.alloc.free(owned_key);
        try self.entries.putNoClobber(self.alloc, owned_key, owned);
    }

    fn copyEntry(alloc: Allocator, entry: Entry) !Entry {
        const models = try alloc.alloc(list_models.ListedModel, entry.models.len);
        var copied: usize = 0;
        errdefer {
            for (models[0..copied]) |*model| {
                model.deinit(alloc);
            }
            alloc.free(models);
        }
        for (entry.models, 0..) |model, i| {
            var copied_model: list_models.ListedModel = .{
                .name = try alloc.dupe(u8, model.name),
                .kind = model.kind,
                .dimensions = model.dimensions,
            };
            errdefer copied_model.deinit(alloc);
            copied_model.display_name = if (model.display_name) |value| try alloc.dupe(u8, value) else null;
            copied_model.capabilities = try dupeStringList(alloc, model.capabilities);
            copied_model.inputs = try dupeStringList(alloc, model.inputs);
            models[i] = copied_model;
            copied = i + 1;
        }
        return .{
            .captured_at_ns = entry.captured_at_ns,
            .ok = entry.ok,
            .err_name = if (entry.err_name.len > 0) try alloc.dupe(u8, entry.err_name) else &.{},
            .models = models,
        };
    }
};

fn dupeStringList(alloc: Allocator, values: []const []const u8) ![][]u8 {
    if (values.len == 0) return &.{};
    const owned = try alloc.alloc([]u8, values.len);
    var copied: usize = 0;
    errdefer {
        for (owned[0..copied]) |value| alloc.free(value);
        alloc.free(owned);
    }
    for (values, owned) |value, *destination| {
        destination.* = try alloc.dupe(u8, value);
        copied += 1;
    }
    return owned;
}

fn dupeStringListConst(alloc: Allocator, values: []const []const u8) ![]const []const u8 {
    const owned = try dupeStringList(alloc, values);
    return owned;
}

/// Deduped inference provider instance gathered from configs.
const Instance = struct {
    tls_ca_file: ?[]const u8 = null,
    allow_private_ips: ?bool = null,
    headers: std.StringArrayHashMapUnmanaged([]u8) = .empty,
    provider: list_models.ProviderTag,
    url: []const u8 = "",
    api_key: ?[]const u8 = null,
    region: []const u8 = "",
    project_id: []const u8 = "",
    location: []const u8 = "",
    credentials_path: []const u8 = "",
    workspace_id: []const u8 = "",
    key: []const u8 = "",
    configured_connection_id: ?[]const u8 = null,
    names: std.ArrayListUnmanaged([]const u8) = .empty,
    sources: std.ArrayListUnmanaged([]const u8) = .empty,
    model_types: std.EnumSet(ConfiguredModelType) = std.EnumSet(ConfiguredModelType).empty,
    configured_models: std.StringArrayHashMapUnmanaged(void) = .{},
};

fn containsString(haystack: []const []const u8, needle: []const u8) bool {
    for (haystack) |value| {
        if (std.mem.eql(u8, value, needle)) return true;
    }
    return false;
}

const ModelsOutcome = struct {
    ok: bool,
    err_name: []const u8 = "",
    models: []list_models.ListedModel = &.{},
};

const ModelsJob = struct {
    tls_ca_file: ?[]const u8 = null,
    allow_private_ips: ?bool = null,
    ep: list_models.Endpoint,
    timeout_ms: u64,
    attempts: ?@import("antfly_local_sources").common_inference_tasks.ProviderAttempts = null,
    arena_state: std.heap.ArenaAllocator,
    result: ?list_models.ListResult = null,
    err: ?anyerror = null,
    cache: ?*Cache = null,
    cache_key: []const u8 = "",
    request_started_ns: u64 = 0,
    ttl_ns: u64 = 0,
    refresh: bool = false,
    cached_err_name: ?[]const u8 = null,
    io: ?std.Io = null,
    request_context: ?RequestContext = null,

    fn run(job: *ModelsJob) std.Io.Cancelable!void {
        job.runControlled() catch |err| {
            job.err = err;
        };
    }

    fn check(job: *const ModelsJob) !void {
        if (job.request_context) |context| try context.check();
    }

    fn cancelled(raw: *const anyopaque) bool {
        const job: *const ModelsJob = @ptrCast(@alignCast(raw));
        job.check() catch return true;
        return false;
    }

    fn runControlled(job: *ModelsJob) !void {
        try job.check();
        const alloc = job.arena_state.allocator();
        const key_lock = if (job.io) |io|
            if (job.cache) |cache| .{ .lock = cache.keyLock(job.cache_key), .io = io } else null
        else
            null;
        if (key_lock) |guard| {
            if (job.request_context != null) {
                while (!guard.lock.tryLock()) {
                    try job.check();
                    try guard.io.sleep(.fromMilliseconds(5), .awake);
                }
            } else try guard.lock.lock(guard.io);
        }
        defer if (key_lock) |guard| guard.lock.unlock(guard.io);
        try job.check();
        if (job.cache) |cache| {
            const now = platform_time.monotonicNs();
            if (cache.lookupCopy(alloc, job.cache_key, now, job.ttl_ns) catch null) |entry| {
                if (!job.refresh or entry.captured_at_ns >= job.request_started_ns) {
                    if (entry.ok) {
                        job.result = .{ .models = entry.models };
                    } else {
                        job.err = error.CachedProviderFailure;
                        job.cached_err_name = entry.err_name;
                    }
                    return;
                }
            }
        }
        var fallback_io_impl: ?std.Io.Threaded = if (job.io == null) std.Io.Threaded.init(std.heap.page_allocator, .{}) else null;
        defer if (fallback_io_impl) |*io_impl| io_impl.deinit();
        const io = job.io orelse fallback_io_impl.?.io();
        var client = httpx.Client.initWithConfig(alloc, io, .{
            .keep_alive = false,
            .equivalent_route = try common_config.provider_transport_route.configured(),
            .attempt_result_observer = if (job.attempts) |*attempts| attempts.observer() else null,
            .tls_ca_file = job.tls_ca_file,
            .address_filter = common_config.inferenceAddressFilter(job.allow_private_ips),
            .cookies_enabled = false,
            .request_origin = if (common_config.validInferenceURL(job.ep.url)) try httpx.Uri.parse(job.ep.url) else null,
            .retry_policy = .{ .max_retries = 0 },
            .request_cancellation = if (job.request_context != null) httpx.CancellationToken.fromCallback(job, cancelled) else null,
        });
        defer client.deinit();
        const timeout_ms = if (job.request_context) |context| @min(if (job.timeout_ms == 0) @as(u64, 5000) else job.timeout_ms, (try context.remainingTimeoutMs()) orelse job.timeout_ms) else job.timeout_ms;
        job.result = list_models.listModels(alloc, &client, job.ep, timeout_ms) catch |err| {
            // A caller deadline/cancellation says nothing about provider health.
            try job.check();
            job.err = err;
            if (job.cache) |cache| cache.store(job.cache_key, .{
                .captured_at_ns = platform_time.monotonicNs(),
                .ok = false,
                .err_name = @constCast(@errorName(err)),
            }) catch {};
            return;
        };
        try job.check();
        if (job.cache) |cache| cache.store(job.cache_key, .{
            .captured_at_ns = platform_time.monotonicNs(),
            .ok = true,
            .models = job.result.?.models,
        }) catch {};
    }
};

/// Build the connections response. All returned memory is owned by `arena`.
pub fn buildConnectionsResponse(
    arena: Allocator,
    sources: Sources,
    cache: ?*Cache,
    opts: BuildOptions,
) !ConnectionsResponse {
    if (opts.request_context) |context| try context.check();
    var kinds: std.EnumSet(ConnectionKind) = .full;
    if (opts.types_filter) |filter| kinds = parseKindFilter(filter);
    const effective_opts = opts;

    var connections = std.ArrayListUnmanaged(Connection).empty;

    if (kinds.contains(.inference) and sources.antfly_provider != null) {
        try appendLocalInferenceConnection(arena, &connections, sources, cache, effective_opts);
    }

    if (sources.node_config) |node_config| {
        try appendConfiguredConnections(arena, &connections, sources, cache, effective_opts, kinds, node_config);
        if (effective_opts.probe and kinds.contains(.external_io)) {
            try resolveExternalIoProbes(
                arena,
                &connections,
                node_config,
                cache,
                effective_opts,
                sources.network_io,
                sources.filesystem_io,
                sources.secret_store,
            );
        }
    }

    if (kinds.contains(.inference)) if (sources.node_config) |config| {
        const view = @import("antfly_local_sources").common_inference_gateway.View{ .providers = &config.registry, .readers = &config.readers, .transcribers = &config.transcribers, .synthesizers = &config.text_to_speech };
        const targets = try view.catalog(arena);
        if (targets.len > 0) {
            var models = std.json.ArrayHashMap([]const ConnectedModel){};
            if (opts.include_models) {
                inline for (std.meta.tags(@import("antfly_local_sources").common_inference_gateway.Task)) |task| {
                    var items: std.ArrayList(ConnectedModel) = .empty;
                    for (targets) |target| {
                        if (target.configured.task != task) continue;
                        const id = try target.idAlloc(arena);
                        try items.append(arena, .{ .name = id, .id = id, .display_name = target.configured.name, .configured = true, .freshness = "configured" });
                    }
                    if (items.items.len > 0) try models.map.put(arena, task.namespace(), items.items);
                }
            }
            try connections.append(arena, .{
                .id = "named-inference",
                .name = "named-inference",
                .display_name = "Configured inference",
                .kind = .inference,
                .status = .configured,
                .sources = &.{"config:registry"},
                .inference = .{ .provider = .antfly, .models = if (opts.include_models) models else null },
            });
        }
    };
    if (opts.request_context) |context| try context.check();
    return .{ .connections = connections.items };
}

fn appendLocalInferenceConnection(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    sources: Sources,
    cache: ?*Cache,
    opts: BuildOptions,
) !void {
    const instance = try arena.create(Instance);
    instance.* = .{
        .provider = .antfly,
        .key = "runtime:local-inference",
    };
    try instance.sources.append(arena, "runtime:local-inference");

    var connection = Connection{
        .id = common_config.local_inference_connection_id,
        .name = common_config.local_inference_connection_id,
        .display_name = "Local inference",
        .kind = .inference,
        .status = .configured,
        .capabilities = &.{ "embedding", "generation", "reranking", "chunking" },
        .sources = &.{"runtime:local-inference"},
        .inference = .{ .provider = .antfly },
    };

    if (opts.include_models) {
        const instances = try arena.alloc(*Instance, 1);
        instances[0] = instance;
        const outcomes = try resolveModels(arena, sources, cache, opts, instances);
        if (outcomes[0]) |outcome| {
            if (outcome.ok) {
                connection.status = .connected;
                connection.inference.?.models = try modelsMapAlloc(arena, outcome.models, instance);
            } else {
                connection.status = .@"error";
                connection.@"error" = outcome.err_name;
            }
        }
    }

    try connections.append(arena, connection);
}

fn parseKindFilter(filter: []const u8) std.EnumSet(ConnectionKind) {
    var kinds = std.EnumSet(ConnectionKind).empty;
    var it = std.mem.splitScalar(u8, filter, ',');
    while (it.next()) |raw| {
        const trimmed = std.mem.trim(u8, raw, " \t");
        if (std.meta.stringToEnum(ConnectionKind, trimmed)) |kind| {
            kinds.insert(kind);
        }
    }
    return kinds;
}

pub fn includeHasModels(include: ?[]const u8) bool {
    const raw = include orelse return false;
    var it = std.mem.splitScalar(u8, raw, ',');
    while (it.next()) |value| {
        if (std.mem.eql(u8, std.mem.trim(u8, value, " \t"), "models")) return true;
    }
    return false;
}

pub fn includeHasStatus(include: ?[]const u8) bool {
    const raw = include orelse return false;
    var it = std.mem.splitScalar(u8, raw, ',');
    while (it.next()) |value| {
        if (std.mem.eql(u8, std.mem.trim(u8, value, " \t"), "status")) return true;
    }
    return false;
}

fn appendConfiguredConnections(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    sources: Sources,
    cache: ?*Cache,
    opts: BuildOptions,
    kinds: std.EnumSet(ConnectionKind),
    node_config: *const common_config.Config,
) !void {
    var it = node_config.connections.iterator();
    while (it.next()) |entry| {
        const cfg = entry.value_ptr.*;
        const kind = connectionKindFromConfig(cfg.kind);
        if (!kinds.contains(kind)) continue;

        switch (kind) {
            .inference => try appendConfiguredInferenceConnection(
                arena,
                connections,
                sources,
                cache,
                opts,
                entry.key_ptr.*,
                cfg,
            ),
            .web_search => try appendConfiguredWebSearchConnection(
                arena,
                connections,
                entry.key_ptr.*,
                cfg,
            ),
            .external_io => try appendConfiguredExternalIoConnection(
                arena,
                connections,
                entry.key_ptr.*,
                cfg,
            ),
            .cdc => try appendConfiguredCdcConnection(
                arena,
                connections,
                sources.snapshot,
                entry.key_ptr.*,
                cfg,
            ),
        }
    }
}

fn appendConfiguredInferenceConnection(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    sources: Sources,
    cache: ?*Cache,
    opts: BuildOptions,
    id: []const u8,
    cfg: common_config.Config.ConnectionConfig,
) !void {
    const inference_cfg = cfg.inference orelse return error.InvalidConfig;
    const provider = std.meta.stringToEnum(list_models.ProviderTag, inference_cfg.provider) orelse return error.InvalidConfig;
    const model_types = try configuredModelTypeSet(inference_cfg.configured_model_types);
    const instance = try instanceFromConnectionConfig(arena, id, provider, inference_cfg, model_types);

    var connection = Connection{
        .id = id,
        .name = id,
        .display_name = cfg.display_name,
        .kind = .inference,
        .status = if (provider == .mock) .connected else .configured,
        .capabilities = cfg.capabilities,
        .sources = try sourcesSlice(arena, "config:connections/{s}", id),
        .inference = .{
            .provider = provider,
            .url = null,
            .region = inference_cfg.region,
            .project_id = inference_cfg.project_id,
            .location = inference_cfg.location,
            .names = inference_cfg.names,
            .configured_model_types = inference_cfg.configured_model_types,
        },
    };

    if (opts.include_models) {
        const instances = try arena.alloc(*Instance, 1);
        instances[0] = instance;
        const outcomes = try resolveModels(arena, sources, cache, opts, instances);
        if (outcomes[0]) |outcome| {
            if (outcome.ok) {
                connection.status = .connected;
                connection.inference.?.models = try modelsMapAlloc(arena, outcome.models, instance);
            } else {
                connection.status = .@"error";
                connection.@"error" = outcome.err_name;
            }
        }
    }

    try connections.append(arena, connection);
}

fn appendConfiguredWebSearchConnection(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    id: []const u8,
    cfg: common_config.Config.ConnectionConfig,
) !void {
    const provider = cfg.provider orelse return error.InvalidConfig;
    const web_search_cfg = cfg.web_search orelse return error.InvalidConfig;
    const connection = Connection{
        .id = id,
        .name = id,
        .display_name = cfg.display_name,
        .provider = provider,
        .kind = .web_search,
        .status = if (isKnownWebSearchProvider(provider)) .configured else .unsupported,
        .capabilities = cfg.capabilities,
        .sources = try sourcesSlice(arena, "config:connections/{s}", id),
        .web_search = .{
            .service = web_search_cfg.service,
            .max_results = web_search_cfg.max_results,
            .timeout_ms = web_search_cfg.timeout_ms,
            .safe_search = web_search_cfg.safe_search,
            .language = web_search_cfg.language,
            .region = web_search_cfg.region,
            .include_content = web_search_cfg.include_content,
            .include_highlights = web_search_cfg.include_highlights,
            .endpoint = web_search_cfg.endpoint,
            .project_id = web_search_cfg.project_id,
            .location = web_search_cfg.location,
            .data_store = web_search_cfg.data_store,
            .serving_config = web_search_cfg.serving_config,
            .include_domains = web_search_cfg.include_domains,
            .exclude_domains = web_search_cfg.exclude_domains,
            .configured = webSearchConfigured(provider, web_search_cfg),
        },
    };

    try connections.append(arena, connection);
}

fn appendConfiguredExternalIoConnection(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    id: []const u8,
    cfg: common_config.Config.ConnectionConfig,
) !void {
    const external_cfg = cfg.external_io orelse return error.InvalidConfig;
    const connection = Connection{
        .id = id,
        .name = id,
        .display_name = cfg.display_name,
        .kind = .external_io,
        .status = .configured,
        .capabilities = cfg.capabilities,
        .sources = try sourcesSlice(arena, "config:connections/{s}", id),
        .external_io = .{
            .protocol = externalIoProtocolFromConfig(external_cfg.protocol),
            .endpoint = external_cfg.endpoint,
            .buckets = external_cfg.buckets,
            .prefix = external_cfg.prefix,
            .hosts = external_cfg.hosts,
        },
    };

    try connections.append(arena, connection);
}

fn appendConfiguredCdcConnection(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    snapshot: ?*const metadata_api.AdminSnapshot,
    id: []const u8,
    cfg: common_config.Config.ConnectionConfig,
) !void {
    const cdc_cfg = cfg.cdc orelse return error.InvalidConfig;
    const table_name = cdc_cfg.table_name orelse return error.InvalidConfig;
    const source_ordinal = cdc_cfg.source_ordinal orelse return error.InvalidConfig;
    const status = if (snapshot) |snap| blk: {
        const table = findTableByName(snap, table_name) orelse break :blk null;
        break :blk findReplicationSourceStatus(snap, table.table_id, source_ordinal);
    } else null;

    var connection = Connection{
        .id = id,
        .name = id,
        .display_name = cfg.display_name,
        .kind = .cdc,
        .status = cdcStatusFromReplicationStatus(status),
        .capabilities = cfg.capabilities,
        .sources = try sourcesSlice(arena, "config:connections/{s}", id),
        .cdc = .{
            .provider = cdc_cfg.provider,
            .table_name = table_name,
            .source_ordinal = source_ordinal,
            .external_table = if (status) |record| nonEmpty(record.external_table) else cdc_cfg.external_table,
            .slot_name = if (status) |record| nonEmpty(record.slot_name) else cdc_cfg.slot_name,
            .publication_name = if (status) |record| nonEmpty(record.publication_name) else cdc_cfg.publication_name,
            .phase = if (status) |record| nonEmpty(record.phase) else null,
            .lag_records = if (status) |record| record.lag_records else null,
            .lag_millis = if (status) |record| record.lag_millis else null,
            .last_success_at_ms = if (status) |record| nonZero(record.last_success_at_ms) else null,
            .last_change_applied_at_ms = if (status) |record| nonZero(record.last_change_applied_at_ms) else null,
            .updated_at_ms = if (status) |record| nonZero(record.updated_at_ms) else null,
        },
    };
    if (status) |record| {
        if (record.last_error.len > 0) connection.@"error" = record.last_error;
    }

    try connections.append(arena, connection);
}

fn connectionKindFromConfig(kind: common_config.Config.ConnectionKind) ConnectionKind {
    return switch (kind) {
        .inference => .inference,
        .web_search => .web_search,
        .external_io => .external_io,
        .cdc => .cdc,
    };
}

fn webSearchConfigured(provider: []const u8, cfg: common_config.Config.WebSearchConnectionConfig) bool {
    if (std.mem.eql(u8, provider, "vertex")) {
        return cfg.data_store != null and (cfg.credentials_path != null or cfg.project_id != null);
    }
    return cfg.api_key != null;
}

fn isKnownWebSearchProvider(provider: []const u8) bool {
    inline for (&.{ "exa", "tavily", "brave", "serper", "you", "linkup", "vertex" }) |known| {
        if (std.mem.eql(u8, provider, known)) return true;
    }
    return false;
}

fn externalIoProtocolFromConfig(protocol: common_config.Config.ExternalIoProtocol) ExternalIoProtocol {
    return switch (protocol) {
        .s3 => .s3,
        .gcs => .gcs,
        .azure_blob => .azure_blob,
        .filesystem => .filesystem,
        .http => .http,
    };
}

fn configuredModelTypeSet(values: []const []const u8) !std.EnumSet(ConfiguredModelType) {
    var set = std.EnumSet(ConfiguredModelType).empty;
    for (values) |value| {
        const model_type = std.meta.stringToEnum(ConfiguredModelType, value) orelse return error.InvalidConfig;
        set.insert(model_type);
    }
    return set;
}

fn instanceFromConnectionConfig(
    arena: Allocator,
    id: []const u8,
    provider: list_models.ProviderTag,
    cfg: common_config.Config.InferenceConnectionConfig,
    model_types: std.EnumSet(ConfiguredModelType),
) !*Instance {
    const instance = try arena.create(Instance);
    instance.* = .{
        .provider = provider,
        .headers = cfg.headers,
        .tls_ca_file = cfg.tls_ca_file,
        .allow_private_ips = cfg.allow_private_ips,
        .url = if (provider == .cloudflare)
            if (cfg.discovery_url) |value|
                try arena.dupe(u8, value)
            else if (cfg.url == null)
                try list_models.cloudflareDiscoveryURL(arena, cfg.account_id orelse return error.InvalidConfig)
            else
                ""
        else if (cfg.url) |value|
            try arena.dupe(u8, value)
        else
            try list_models.defaultDiscoveryURL(arena, provider, cfg.region),
        .api_key = if (cfg.api_key) |value| try arena.dupe(u8, value) else null,
        .region = if (cfg.region) |value| try arena.dupe(u8, value) else "",
        .project_id = if (cfg.project_id) |value| try arena.dupe(u8, value) else "",
        .location = if (cfg.location) |value| try arena.dupe(u8, value) else "",
        .credentials_path = if (cfg.credentials_path) |value| try arena.dupe(u8, value) else "",
        .workspace_id = if (cfg.workspace_id orelse (if (provider == .anthropic) @import("antfly_platform").env.getenv("ANTHROPIC_WORKSPACE_ID") else null)) |value| try arena.dupe(u8, value) else "",
        .key = try std.fmt.allocPrint(arena, "config:connections/{s}", .{id}),
        .model_types = model_types,
        .configured_connection_id = id,
    };
    for (cfg.names) |name| try instance.names.append(arena, name);
    try instance.sources.append(arena, instance.key);
    return instance;
}

fn sourcesSlice(arena: Allocator, comptime fmt: []const u8, name: []const u8) ![]const []const u8 {
    const out = try arena.alloc([]const u8, 1);
    out[0] = try std.fmt.allocPrint(arena, fmt, .{name});
    return out;
}

fn cdcStatusFromReplicationStatus(status: ?*const table_manager.ReplicationSourceStatusRecord) ConnectionStatus {
    const record = status orelse return .configured;
    if (record.last_error.len > 0 or record.failure_class.len > 0 or std.mem.eql(u8, record.phase, "failed")) {
        return .@"error";
    }
    if (record.phase.len > 0 and !std.mem.eql(u8, record.phase, "configured")) return .connected;
    return .configured;
}

fn findTableByName(snapshot: *const metadata_api.AdminSnapshot, table_name: []const u8) ?*const table_manager.TableRecord {
    for (snapshot.tables) |*table| {
        if (std.mem.eql(u8, table.name, table_name)) return table;
    }
    return null;
}

fn findReplicationSourceStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    table_id: u64,
    source_ordinal: u32,
) ?*const table_manager.ReplicationSourceStatusRecord {
    for (snapshot.replication_source_statuses) |*status| {
        if (status.table_id == table_id and status.source_ordinal == source_ordinal) return status;
    }
    return null;
}

fn nonEmpty(value: []const u8) ?[]const u8 {
    return if (value.len > 0) value else null;
}

fn nonZero(value: u64) ?u64 {
    return if (value == 0) null else value;
}

/// Group listed models by task type into the wire map, marking models that a
/// config references as configured.
fn modelsMapAlloc(arena: Allocator, models: []const list_models.ListedModel, instance: *const Instance) !std.json.ArrayHashMap([]const ConnectedModel) {
    var groups = std.StringArrayHashMapUnmanaged(std.ArrayListUnmanaged(ConnectedModel)){};
    for (models) |model| {
        const group_key = model.kind.groupKey();
        const gop = try groups.getOrPut(arena, group_key);
        if (!gop.found_existing) gop.value_ptr.* = .empty;
        try gop.value_ptr.append(arena, .{
            .name = try arena.dupe(u8, model.name),
            .display_name = if (model.display_name) |value| try arena.dupe(u8, value) else null,
            .dimensions = model.dimensions,
            .configured = if (instance.configured_models.contains(model.name)) true else null,
            .capabilities = if (model.capabilities.len > 0) try dupeStringListConst(arena, model.capabilities) else null,
            .inputs = if (model.inputs.len > 0) try dupeStringListConst(arena, model.inputs) else null,
        });
    }
    var map = std.json.ArrayHashMap([]const ConnectedModel){};
    var it = groups.iterator();
    while (it.next()) |entry| {
        try map.map.put(arena, entry.key_ptr.*, entry.value_ptr.items);
    }
    return map;
}

/// Resolve model listings per instance, serving from the cache when fresh and
/// using bounded shared-runtime fanout for live calls.
fn resolveModels(
    arena: Allocator,
    sources: Sources,
    cache: ?*Cache,
    opts: BuildOptions,
    instances: []const *Instance,
) ![]?ModelsOutcome {
    const outcomes = try arena.alloc(?ModelsOutcome, instances.len);
    @memset(outcomes, null);

    const now_ns = platform_time.monotonicNs();

    // Pending live fetches after cache lookups and local fast paths.
    var pending = std.ArrayListUnmanaged(struct { index: usize, job: *ModelsJob }).empty;
    var scratch = @import("antfly_platform").allocator.SynchronizedAllocator.forScratch(arena);
    defer for (pending.items) |item| item.job.arena_state.deinit();

    for (instances, 0..) |instance, i| {
        if (opts.request_context) |context| try context.check();
        if (!instance.provider.supportsDiscovery() or (instance.provider == .cloudflare and instance.url.len == 0)) continue;
        if (instance.provider == .mock) {
            const result = try list_models.listModels(arena, undefined, .{ .provider = .mock }, opts.timeout_ms);
            outcomes[i] = .{ .ok = true, .models = result.models };
            continue;
        }

        // Embedded inference node: call in-process when available and the
        // instance has no remote URL override.
        if (instance.provider == .antfly and instance.url.len == 0 or
            (instance.provider == .antfly and instance.headers.count() == 0 and instance.tls_ca_file == null and instance.allow_private_ips == null and sources.inference_api_url != null and std.mem.eql(u8, instance.url, sources.inference_api_url.?)))
        {
            if (sources.antfly_provider) |provider| {
                if (provider.list_models_json) |list_fn| {
                    if (managed_embedder.AntflyProviderBoundary.call(
                        "list_models_json",
                        provider.boundary_dispatch,
                        list_fn,
                        .{ provider.ptr, arena },
                    )) |body| {
                        const result = try list_models.parseAntflyModels(arena, body);
                        outcomes[i] = .{ .ok = true, .models = result.models };
                    } else |err| {
                        outcomes[i] = .{ .ok = false, .err_name = @errorName(err) };
                    }
                    continue;
                }
            }
        }

        const api_key = resolveInferenceApiKey(arena, sources.secret_store, instance.api_key) catch |err| {
            outcomes[i] = .{ .ok = false, .err_name = @errorName(err) };
            continue;
        };

        if ((instance.headers.count() != 0 or instance.tls_ca_file != null or instance.allow_private_ips != null) and !common_config.validInferenceURL(instance.url)) {
            outcomes[i] = .{ .ok = false, .err_name = @errorName(error.InvalidConnectionURL) };
            continue;
        }
        const headers = common_config.resolveInferenceHeaders(arena, sources.secret_store, instance.headers) catch |err| {
            if (err == error.OutOfMemory) return err;
            outcomes[i] = .{ .ok = false, .err_name = @errorName(err) };
            continue;
        };

        const cache_key = try discoveryCacheKeyAlloc(arena, instance, api_key, headers);
        if (!opts.refresh) {
            if (cache) |c| {
                if (try c.lookupCopy(arena, cache_key, now_ns, opts.ttl_ns)) |entry| {
                    outcomes[i] = .{
                        .ok = entry.ok,
                        .err_name = entry.err_name,
                        .models = entry.models,
                    };
                    continue;
                }
            }
        }

        const job = try arena.create(ModelsJob);
        job.* = .{
            .tls_ca_file = instance.tls_ca_file,
            .allow_private_ips = instance.allow_private_ips,
            .ep = .{
                .provider = instance.provider,
                .url = instance.url,
                .api_key = api_key,
                .headers = headers,
                .region = instance.region,
                .project_id = instance.project_id,
                .location = instance.location,
                .credentials_path = instance.credentials_path,
                .workspace_id = instance.workspace_id,
            },
            .timeout_ms = opts.timeout_ms,
            .attempts = if (instance.configured_connection_id) |id| .{
                .connection = id,
                .task = "discover",
                .model = "",
            } else null,
            .arena_state = std.heap.ArenaAllocator.init(scratch.allocator()),
            .cache = cache,
            .cache_key = cache_key,
            .request_started_ns = now_ns,
            .ttl_ns = opts.ttl_ns,
            .refresh = opts.refresh,
            .io = sources.network_io,
            .request_context = opts.request_context,
        };
        try pending.append(arena, .{ .index = i, .job = job });
    }

    // Run pending jobs in capped batches on the server-owned std.Io runtime.
    // This bounds process resources across requests instead of creating an OS
    // thread per connection. Embedded/test callers without a runtime execute
    // sequentially and retain identical semantics.
    const max_workers = @min(@max(opts.max_workers, 1), 64);
    var offset: usize = 0;
    while (offset < pending.items.len) {
        if (opts.request_context) |context| try context.check();
        const end = @min(pending.items.len, offset + max_workers);
        if (sources.network_io) |io| {
            var group: std.Io.Group = .init;
            defer group.cancel(io);
            for (pending.items[offset..end]) |item| {
                group.concurrent(io, ModelsJob.run, .{item.job}) catch |err| {
                    item.job.err = err;
                };
            }
            try group.await(io);
        } else {
            for (pending.items[offset..end]) |item| item.job.run() catch |err| {
                item.job.err = err;
            };
        }
        offset = end;
    }
    if (opts.request_context) |context| try context.check();

    for (pending.items) |item| {
        var outcome: ModelsOutcome = undefined;
        if (item.job.result) |result| {
            // Copy out of the job arena into the response arena.
            const models = try arena.alloc(list_models.ListedModel, result.models.len);
            for (result.models, 0..) |model, i| {
                models[i] = .{
                    .name = try arena.dupe(u8, model.name),
                    .display_name = if (model.display_name) |value| try arena.dupe(u8, value) else null,
                    .kind = model.kind,
                    .dimensions = model.dimensions,
                };
            }
            outcome = .{ .ok = true, .models = models };
        } else {
            outcome = .{ .ok = false, .err_name = if (item.job.cached_err_name) |name| try arena.dupe(u8, name) else @errorName(item.job.err orelse error.Unknown) };
        }
        outcomes[item.index] = outcome;
    }

    return outcomes;
}

const ProbeResult = struct {
    status: ConnectionStatus,
    err_name: ?[]const u8 = null,
};

const ObjectProbeJob = struct {
    cfg: common_config.Config.ExternalIoConnectionConfig,
    timeout_ms: u64,
    arena_state: std.heap.ArenaAllocator,
    failed_bucket: ?usize = null,
    err: ?anyerror = null,
    cache: ?*Cache = null,
    cache_key: []const u8 = "",
    request_started_ns: u64 = 0,
    ttl_ns: u64 = 0,
    refresh: bool = false,
    cached_err_name: ?[]const u8 = null,
    network_io: ?std.Io = null,
    filesystem_io: ?std.Io = null,

    fn run(job: *ObjectProbeJob) std.Io.Cancelable!void {
        const key_lock = if (job.network_io) |io|
            if (job.cache) |cache| .{ .lock = cache.keyLock(job.cache_key), .io = io } else null
        else
            null;
        if (key_lock) |guard| guard.lock.lockUncancelable(guard.io);
        defer if (key_lock) |guard| guard.lock.unlock(guard.io);
        if (job.cache) |cache| {
            const now = platform_time.monotonicNs();
            if (cache.lookupCopy(job.arena_state.allocator(), job.cache_key, now, job.ttl_ns) catch null) |entry| {
                if (!job.refresh or entry.captured_at_ns >= job.request_started_ns) {
                    if (!entry.ok) {
                        job.err = error.CachedProbeFailure;
                        job.cached_err_name = entry.err_name;
                    }
                    return;
                }
            }
        }
        probeObjectBuckets(
            job.arena_state.allocator(),
            job.cfg,
            job.timeout_ms,
            &job.failed_bucket,
            job.network_io,
            job.filesystem_io,
        ) catch |err| {
            job.err = err;
            if (job.cache) |cache| cache.store(job.cache_key, .{
                .captured_at_ns = platform_time.monotonicNs(),
                .ok = false,
                .err_name = @constCast(@errorName(err)),
            }) catch {};
            return;
        };
        if (job.cache) |cache| cache.store(job.cache_key, .{
            .captured_at_ns = platform_time.monotonicNs(),
            .ok = true,
        }) catch {};
    }
};

/// Probes configured object-store connections concurrently through a bounded worker
/// pool. One worker resolves credentials once and reuses one HTTP client for
/// every bucket belonging to that connection.
fn resolveExternalIoProbes(
    arena: Allocator,
    connections: *std.ArrayListUnmanaged(Connection),
    node_config: *const common_config.Config,
    cache: ?*Cache,
    opts: BuildOptions,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
    secret_store: ?*common_secrets.FileStore,
) !void {
    const Pending = struct {
        connection_index: usize,
        cache_key: []const u8,
        job: *ObjectProbeJob,
    };
    var pending = std.ArrayListUnmanaged(Pending).empty;
    var scratch = @import("antfly_platform").allocator.SynchronizedAllocator.forScratch(arena);
    defer for (pending.items) |item| item.job.arena_state.deinit();
    const now_ns = platform_time.monotonicNs();

    for (connections.items, 0..) |*connection, connection_index| {
        if (connection.kind != .external_io) continue;
        const protocol = connection.external_io.?.protocol;
        if (protocol == .filesystem) {
            const configured = node_config.connections.get(connection.id) orelse return error.InvalidConfig;
            const cfg = configured.external_io orelse return error.InvalidConfig;
            probeFilesystemRoot(cfg.root orelse "", filesystem_io) catch |err| {
                connection.status = .@"error";
                connection.@"error" = @errorName(err);
                continue;
            };
            connection.status = .connected;
            continue;
        }
        if (protocol != .s3 and protocol != .gcs and protocol != .azure_blob) {
            connection.status = .unsupported;
            continue;
        }
        const configured = node_config.connections.get(connection.id) orelse return error.InvalidConfig;
        const raw_cfg = configured.external_io orelse return error.InvalidConfig;
        var resolved_credentials = common_config.Config.resolveExternalIoCredentials(arena, raw_cfg, secret_store) catch |err| {
            connection.status = .@"error";
            connection.@"error" = @errorName(err);
            continue;
        };
        const cfg = resolved_credentials.apply(raw_cfg);
        if (cfg.buckets.len == 0) {
            connection.status = .@"error";
            connection.@"error" = "MissingBucketAllowlist";
            continue;
        }

        const cache_key = try objectProbeCacheKeyAlloc(arena, connection.id, cfg);
        if (!opts.refresh) {
            if (cache) |c| {
                if (try c.lookupCopy(arena, cache_key, now_ns, opts.ttl_ns)) |entry| {
                    connection.status = if (entry.ok) .connected else .@"error";
                    connection.@"error" = if (entry.ok) null else entry.err_name;
                    continue;
                }
            }
        }

        const job = try arena.create(ObjectProbeJob);
        job.* = .{
            .cfg = cfg,
            .timeout_ms = @max(opts.timeout_ms, 1),
            .arena_state = std.heap.ArenaAllocator.init(scratch.allocator()),
            .cache = cache,
            .cache_key = cache_key,
            .request_started_ns = now_ns,
            .ttl_ns = opts.ttl_ns,
            .refresh = opts.refresh,
            .network_io = network_io,
            .filesystem_io = filesystem_io,
        };
        try pending.append(arena, .{ .connection_index = connection_index, .cache_key = cache_key, .job = job });
    }

    const max_workers = @min(@max(opts.max_workers, 1), 64);
    var offset: usize = 0;
    while (offset < pending.items.len) {
        const end = @min(pending.items.len, offset + max_workers);
        if (network_io) |runtime_io| {
            var group: std.Io.Group = .init;
            for (pending.items[offset..end]) |item| {
                group.concurrent(runtime_io, ObjectProbeJob.run, .{item.job}) catch |err| {
                    item.job.err = err;
                };
            }
            try group.await(runtime_io);
        } else {
            for (pending.items[offset..end]) |item| item.job.run() catch |err| {
                item.job.err = err;
            };
        }
        offset = end;
    }

    for (pending.items) |item| {
        const connection = &connections.items[item.connection_index];
        const outcome: ProbeResult = if (item.job.err) |err| .{
            .status = .@"error",
            .err_name = if (item.job.failed_bucket) |bucket_index|
                try std.fmt.allocPrint(arena, "bucket {s}: {s}", .{ item.job.cfg.buckets[bucket_index], @errorName(err) })
            else if (item.job.cached_err_name) |name| try arena.dupe(u8, name) else @errorName(err),
        } else .{ .status = .connected };
        connection.status = outcome.status;
        connection.@"error" = outcome.err_name;

        if (cache) |c| {
            c.store(item.cache_key, .{
                // TTL starts when the probe completes, not before potentially
                // slow credential resolution and network I/O.
                .captured_at_ns = platform_time.monotonicNs(),
                .ok = outcome.status == .connected,
                .err_name = @constCast(outcome.err_name orelse ""),
            }) catch |err| {
                std.log.warn("connections: probe cache store failed err={}", .{err});
            };
        }
    }
}

fn discoveryCacheKeyAlloc(arena: Allocator, instance: *const Instance, api_key: ?[]const u8, headers: []const [2][]const u8) ![]const u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    for ([_][]const u8{ instance.key, @tagName(instance.provider), instance.url, instance.region, instance.project_id, instance.location, instance.credentials_path, instance.workspace_id }) |value| {
        hashProbeField(&hash, value);
    }
    hashProbeOptionalField(&hash, api_key);
    hashProbeOptionalField(&hash, instance.tls_ca_file);
    hashProbeOptionalField(&hash, if (instance.allow_private_ips) |allowed| if (allowed) "allow" else "deny" else null);
    for (headers) |header| {
        hashProbeField(&hash, header[0]);
        hashProbeField(&hash, header[1]);
    }
    return try arena.dupe(u8, &std.fmt.bytesToHex(hash.finalResult(), .lower));
}

fn objectProbeCacheKeyAlloc(arena: Allocator, name: []const u8, cfg: common_config.Config.ExternalIoConnectionConfig) ![]u8 {
    // Credential material participates in identity so rotation invalidates a
    // stale probe, but only its cryptographic digest is retained as a cache
    // key. A full digest also makes cross-connection aliasing negligible.
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hashProbeField(&hash, name);
    hashProbeField(&hash, @tagName(cfg.protocol));
    hashProbeOptionalField(&hash, cfg.endpoint);
    hashProbeOptionalField(&hash, cfg.region);
    hashProbeField(&hash, @tagName(cfg.addressing_style));
    hashProbeField(&hash, if (cfg.use_ssl orelse true) "tls" else "plain");
    for (cfg.buckets) |bucket| hashProbeField(&hash, bucket);
    hashProbeField(&hash, @tagName(cfg.credentials.source));
    hashProbeOptionalField(&hash, cfg.credentials.access_key_id);
    hashProbeOptionalField(&hash, cfg.credentials.secret_access_key);
    hashProbeOptionalField(&hash, cfg.credentials.session_token);
    hashProbeOptionalField(&hash, cfg.credentials.profile);
    hashProbeOptionalField(&hash, cfg.credentials.shared_credentials_file);
    hashProbeOptionalField(&hash, cfg.credentials.role_arn);
    hashProbeOptionalField(&hash, cfg.credentials.token_file);
    hashProbeOptionalField(&hash, cfg.credentials.session_name);
    hashProbeOptionalField(&hash, cfg.credentials.sts_endpoint);
    hashProbeOptionalField(&hash, cfg.project_id);
    hashProbeOptionalField(&hash, cfg.upload_endpoint);
    hashProbeField(&hash, @tagName(cfg.gcs_credentials.source));
    hashProbeOptionalField(&hash, cfg.gcs_credentials.bearer_token);
    hashProbeOptionalField(&hash, cfg.gcs_credentials.service_account_json);
    hashProbeOptionalField(&hash, cfg.gcs_credentials.credentials_path);
    hashProbeOptionalField(&hash, cfg.gcs_credentials.scope);
    hashProbeOptionalField(&hash, cfg.account);
    hashProbeField(&hash, @tagName(cfg.azure_credentials.source));
    inline for (common_config.Config.azure_credential_fields) |field| hashProbeOptionalField(&hash, @field(cfg.azure_credentials, field));
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hash.final(&digest);
    const digest_hex = std.fmt.bytesToHex(digest, .lower);
    return try std.fmt.allocPrint(arena, "objectstore\x1f{s}", .{digest_hex});
}

fn hashProbeField(hash: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    const len: u64 = @intCast(value.len);
    hash.update(std.mem.asBytes(&len));
    hash.update(value);
}

fn hashProbeOptionalField(hash: *std.crypto.hash.sha2.Sha256, value: ?[]const u8) void {
    if (value) |present| {
        hash.update(&.{1});
        hashProbeField(hash, present);
    } else {
        hash.update(&.{0});
    }
}

fn probeS3Buckets(
    arena: Allocator,
    cfg: common_config.Config.ExternalIoConnectionConfig,
    timeout_ms: u64,
    failed_bucket: *?usize,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !void {
    var dynamic_credentials: ?aws.Credentials = null;
    defer if (dynamic_credentials) |*credentials| credentials.deinit(arena);

    if (cfg.credentials.source != .static) {
        var io_impl: ?std.Io.Threaded = if (network_io == null) std.Io.Threaded.init(arena, .{}) else null;
        defer if (io_impl) |*owned| owned.deinit();
        var http = httpx.Client.initWithConfig(arena, network_io orelse io_impl.?.io(), .{ .timeouts = .{
            .connect_ms = timeout_ms,
            .read_ms = timeout_ms,
            .write_ms = timeout_ms,
            .request_ms = timeout_ms,
        } });
        defer http.deinit();
        var credential_cache: aws.CredentialCache = .{};
        defer credential_cache.deinit(arena);
        const source: aws.CredentialSource = switch (cfg.credentials.source) {
            .default => .default,
            .static => unreachable,
            .profile => .{ .profile = .{
                .name = cfg.credentials.profile orelse return error.InvalidConnectionCredentials,
                .shared_credentials_file = cfg.credentials.shared_credentials_file,
            } },
            .web_identity => .{ .web_identity = .{
                .role_arn = cfg.credentials.role_arn orelse return error.InvalidConnectionCredentials,
                .token_file = cfg.credentials.token_file orelse return error.InvalidConnectionCredentials,
                .session_name = cfg.credentials.session_name orelse "antfly-connection-probe",
                .sts_endpoint = cfg.credentials.sts_endpoint,
            } },
        };
        var lease = try credential_cache.getLeaseForSourceWithIo(
            arena,
            &http,
            filesystem_io,
            cfg.region orelse "us-east-1",
            source,
        );
        defer lease.release();
        const credentials = lease.credentials();
        dynamic_credentials = .{
            .access_key_id = try arena.dupe(u8, credentials.access_key_id),
            .secret_access_key = try arena.dupe(u8, credentials.secret_access_key),
            .session_token = if (credentials.session_token) |value| try arena.dupe(u8, value) else null,
            .expires_at_unix = credentials.expires_at_unix,
        };
    }

    const access_key_id = if (dynamic_credentials) |credentials| credentials.access_key_id else cfg.credentials.access_key_id orelse return error.InvalidConnectionCredentials;
    const secret_access_key = if (dynamic_credentials) |credentials| credentials.secret_access_key else cfg.credentials.secret_access_key orelse return error.InvalidConnectionCredentials;
    const session_token = if (dynamic_credentials) |credentials| credentials.session_token else cfg.credentials.session_token;
    var s3_config = try objectstore.s3.fromEnvAlloc(
        arena,
        cfg.endpoint,
        cfg.use_ssl orelse true,
        access_key_id,
        secret_access_key,
        session_token,
        cfg.region,
        switch (cfg.addressing_style) {
            .path => .path,
            .virtual_hosted => .virtual_hosted,
        },
    );
    s3_config.request_timeout_ms = timeout_ms;
    try s3_config.setSseKmsKeyId(arena, cfg.sse_kms_key_id);
    s3_config.io = network_io;
    var s3_client = try objectstore.s3.Client.init(arena, s3_config);
    var client = s3_client.client();
    defer client.deinit();
    for (cfg.buckets, 0..) |bucket, bucket_index| {
        const exists = client.bucketExists(bucket) catch |err| {
            failed_bucket.* = bucket_index;
            return err;
        };
        if (!exists) {
            failed_bucket.* = bucket_index;
            return error.BucketNotFound;
        }
    }
}

fn probeObjectBuckets(
    arena: Allocator,
    cfg: common_config.Config.ExternalIoConnectionConfig,
    timeout_ms: u64,
    failed_bucket: *?usize,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !void {
    return switch (cfg.protocol) {
        .s3 => probeS3Buckets(arena, cfg, timeout_ms, failed_bucket, network_io, filesystem_io),
        .gcs => probeGcsBuckets(arena, cfg, timeout_ms, failed_bucket, network_io, filesystem_io),
        .azure_blob => probeAzureContainers(arena, cfg, timeout_ms, failed_bucket, network_io, filesystem_io),
        else => error.InvalidConfig,
    };
}

fn probeGcsBuckets(
    arena: Allocator,
    cfg: common_config.Config.ExternalIoConnectionConfig,
    timeout_ms: u64,
    failed_bucket: *?usize,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !void {
    var gcs_cfg = try backups_api.gcsConfigForConnection(arena, cfg, network_io, filesystem_io);
    gcs_cfg.request_timeout_ms = timeout_ms;
    var gcs = try objectstore.Gcs.JsonApiClient.init(arena, gcs_cfg);
    var client = gcs.client();
    defer client.deinit();
    for (cfg.buckets, 0..) |bucket, bucket_index| {
        const exists = client.bucketExists(bucket) catch |err| {
            failed_bucket.* = bucket_index;
            return err;
        };
        if (!exists) {
            failed_bucket.* = bucket_index;
            return error.BucketNotFound;
        }
    }
}

fn probeAzureContainers(
    arena: Allocator,
    cfg: common_config.Config.ExternalIoConnectionConfig,
    timeout_ms: u64,
    failed_bucket: *?usize,
    network_io: ?std.Io,
    filesystem_io: ?std.Io,
) !void {
    var azure_cfg = try backups_api.azureConfigForConnection(arena, cfg, null, network_io, filesystem_io);
    azure_cfg.request_timeout_ms = timeout_ms;
    var azure = try objectstore.Azure.Client.init(arena, azure_cfg);
    var client = azure.client();
    defer client.deinit();
    for (cfg.buckets, 0..) |bucket, bucket_index| {
        errdefer failed_bucket.* = bucket_index;
        if (!try client.bucketExists(bucket)) return error.BucketNotFound;
    }
}

fn probeFilesystemRoot(root: []const u8, shared_io: ?std.Io) !void {
    if (!std.fs.path.isAbsolute(root)) return error.InvalidFilesystemRoot;
    var io_impl: ?std.Io.Threaded = if (shared_io == null) std.Io.Threaded.init(std.heap.page_allocator, .{}) else null;
    defer if (io_impl) |*owned| owned.deinit();
    const io = shared_io orelse io_impl.?.io();
    var dir = try std.Io.Dir.openDirAbsolute(io, root, .{});
    defer dir.close(io);
}

// --- Tests ---

const table_manager = @import("../metadata/table_manager.zig");

test "httpx inference gateway discovery cache follows credential rotation and network policy" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var instance: Instance = .{ .provider = .openai, .url = "https://gateway.internal", .key = "config:connections/gateway" };
    const headers: []const [2][]const u8 = &.{.{ "X-Gateway-Key", "first" }};
    const original = try discoveryCacheKeyAlloc(a, &instance, "key-one", headers);
    try std.testing.expectEqualStrings(original, try discoveryCacheKeyAlloc(a, &instance, "key-one", headers));
    try std.testing.expect(!std.mem.eql(u8, original, try discoveryCacheKeyAlloc(a, &instance, "key-two", headers)));
    try std.testing.expect(!std.mem.eql(u8, original, try discoveryCacheKeyAlloc(a, &instance, "key-one", &.{.{ "X-Gateway-Key", "second" }})));
    instance.allow_private_ips = false;
    try std.testing.expect(!std.mem.eql(u8, original, try discoveryCacheKeyAlloc(a, &instance, "key-one", headers)));
}

test "object probe cache identity covers every bucket and credential source" {
    const alloc = std.testing.allocator;
    var first = common_config.Config.ExternalIoConnectionConfig{
        .protocol = .s3,
        .buckets = @constCast(&[_][]u8{ @constCast("bucket-one"), @constCast("bucket-two") }),
        .credentials = .{ .source = .profile, .profile = @constCast("reader-a") },
    };
    const first_key = try objectProbeCacheKeyAlloc(alloc, "archive", first);
    defer alloc.free(first_key);
    first.buckets = @constCast(&[_][]u8{ @constCast("bucket-one"), @constCast("bucket-three") });
    const bucket_key = try objectProbeCacheKeyAlloc(alloc, "archive", first);
    defer alloc.free(bucket_key);
    try std.testing.expect(!std.mem.eql(u8, first_key, bucket_key));
    first.credentials.profile = @constCast("reader-b");
    const credential_key = try objectProbeCacheKeyAlloc(alloc, "archive", first);
    defer alloc.free(credential_key);
    try std.testing.expect(!std.mem.eql(u8, bucket_key, credential_key));
}

test "httpx inference gateway and object probes retain cached worker errors in the response" {
    var response = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer response.deinit();
    const a = response.allocator();
    var cache = Cache.init(std.testing.allocator);
    defer cache.deinit();
    // A refresh bypasses the initial cache lookup. Model a peer completing
    // its probe after this request started so each worker consumes that result.
    const failure: Cache.Entry = .{ .ok = false, .captured_at_ns = std.math.maxInt(u64), .err_name = @constCast("cached failure") };
    var instance: Instance = .{ .provider = .openai, .key = "configured-provider" };
    try cache.store(try discoveryCacheKeyAlloc(a, &instance, null, &.{}), failure);
    const outcomes = try resolveModels(a, .{}, &cache, .{ .refresh = true }, &.{&instance});
    try std.testing.expectEqualStrings(failure.err_name, outcomes[0].?.err_name);

    var config = try common_config.Config.parseFromSlice(std.testing.allocator,
        \\{"connections":{"archive":{"kind":"external_io","capabilities":["backup.write"],"external_io":{"protocol":"s3","buckets":["archive"]}}}}
    );
    defer config.deinit();
    const cfg = config.connections.get("archive").?.external_io.?;
    try cache.store(try objectProbeCacheKeyAlloc(a, "archive", cfg), failure);
    const result = try buildConnectionsResponse(a, .{ .node_config = &config }, &cache, .{ .refresh = true, .probe = true, .types_filter = "external_io" });
    try std.testing.expectEqual(1, result.connections.len);
    try std.testing.expectEqualStrings(failure.err_name, result.connections[0].@"error".?);
}

test "connection filesystem probes use the explicit filesystem authority" {
    const alloc = std.testing.allocator;
    var network_impl = std.Io.Threaded.init(alloc, .{});
    defer network_impl.deinit();
    const NetworkOnly = struct {
        fn rejectDirectory(_: ?*anyopaque, _: std.Io.Dir, _: []const u8, _: std.Io.Dir.OpenOptions) std.Io.Dir.OpenError!std.Io.Dir {
            return error.AccessDenied;
        }
    };
    var network_vtable = network_impl.io().vtable.*;
    network_vtable.dirOpenDir = NetworkOnly.rejectDirectory;
    const network_io: std.Io = .{ .userdata = network_impl.io().userdata, .vtable = &network_vtable };
    var filesystem_impl = std.Io.Threaded.init(alloc, .{});
    defer filesystem_impl.deinit();
    const filesystem_io = filesystem_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(filesystem_io, ".", alloc);
    defer alloc.free(root);
    const json = try std.fmt.allocPrint(alloc,
        \\{{"connections":{{"local":{{"kind":"external_io","capabilities":["backup.write"],"external_io":{{"protocol":"filesystem","root":"{s}"}}}}}}}}
    , .{root});
    defer alloc.free(json);
    var config = try common_config.Config.parseFromSlice(alloc, json);
    defer config.deinit();
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const response = try buildConnectionsResponse(
        arena_state.allocator(),
        .{
            .node_config = &config,
            .network_io = network_io,
            .filesystem_io = filesystem_io,
        },
        null,
        .{ .types_filter = "external_io", .probe = true },
    );
    try std.testing.expectEqual(@as(usize, 1), response.connections.len);
    try std.testing.expectEqual(ConnectionStatus.connected, response.connections[0].status);
}

test "connection cache remains valid across every allocation failure" {
    const Runner = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var source = try list_models.parseAntflyModels(alloc,
                \\{ "allow_downloads": false, "embedders": { "owner/model": {
                \\  "dimensions": 768, "capabilities": ["dense", "sparse"],
                \\  "inputs": ["text", "image"], "qualified_limits": { "max_tokens": 256 }
                \\} } }
            );
            defer source.deinit(alloc);
            source.models[0].display_name = try alloc.dupe(u8, "Model");
            var cache = Cache.init(alloc);
            defer cache.deinit();
            try cache.store("provider", .{
                .captured_at_ns = 1,
                .ok = false,
                .err_name = @constCast("first failure"),
                .models = source.models,
            });
            try cache.store("provider", .{
                .captured_at_ns = 2,
                .ok = true,
                .models = source.models,
            });
            var owned = (try cache.lookupCopy(alloc, "provider", 2, 1)).?;
            defer owned.deinitOwned(alloc);
            try std.testing.expect(owned.ok);
            try std.testing.expectEqual(@as(usize, 1), owned.models.len);
            const model = owned.models[0];
            try std.testing.expectEqualStrings("Model", model.display_name.?);
            try std.testing.expectEqualStrings("dense", model.capabilities[0]);
            try std.testing.expectEqualStrings("image", model.inputs[1]);

            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const models = try modelsMapAlloc(arena.allocator(), owned.models, &.{ .provider = .antfly });
            const json = try std.json.Stringify.valueAlloc(alloc, models, .{ .emit_null_optional_fields = false });
            defer alloc.free(json);
            try std.testing.expect(std.mem.indexOf(u8, json, "\"capabilities\":[\"dense\",\"sparse\"]") != null);
            try std.testing.expect(std.mem.indexOf(u8, json, "\"inputs\":[\"text\",\"image\"]") != null);
            // Artifact qualification and download policy are inference details,
            // not fields of the provider-neutral connection model contract.
            try std.testing.expect(std.mem.indexOf(u8, json, "qualified_limits") == null);
            try std.testing.expect(std.mem.indexOf(u8, json, "allow_downloads") == null);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Runner.run, .{});
}

test "build response exposes embedded inference as a local connection" {
    var arena_state = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena_state.deinit();

    const provider = managed_embedder.AntflyProvider{
        .ptr = undefined,
        .embed_dense_texts = undefined,
        .embed_sparse_texts = undefined,
    };
    const response = try buildConnectionsResponse(
        arena_state.allocator(),
        .{ .antfly_provider = provider },
        null,
        .{ .types_filter = "inference" },
    );

    try std.testing.expectEqual(@as(usize, 1), response.connections.len);
    try std.testing.expectEqualStrings("local-inference", response.connections[0].id);
    try std.testing.expectEqual(ConnectionKind.inference, response.connections[0].kind);
    try std.testing.expectEqual(list_models.ProviderTag.antfly, response.connections[0].inference.?.provider);
}

test "inference connection operations are allowlisted" {
    try std.testing.expectEqualStrings("models.generate", inferenceCapability("generate").?);
    try std.testing.expectEqualStrings("models.embed", inferenceCapability("embed").?);
    try std.testing.expect(inferenceCapability("../models") == null);

    const embed_only = &.{"models.embed"};
    try common_config.requireInferenceCapability(embed_only, inferenceCapability("embed").?);
    try std.testing.expectError(error.ConnectionCapabilityMissing, common_config.requireInferenceCapability(embed_only, inferenceCapability("generate").?));

    const alloc = std.testing.allocator;
    var cfg = try common_config.Config.parseFromSlice(alloc,
        \\{
        \\  "connections": {
        \\    "embed-only": {
        \\      "kind": "inference",
        \\      "capabilities": ["models.embed"],
        \\      "inference": { "provider": "antfly", "url": "https://platform.antfly.io" }
        \\    }
        \\  }
        \\}
    );
    defer cfg.deinit();
    try std.testing.expectError(error.ConnectionCapabilityMissing, invokeInferenceConnection(alloc, null, &cfg, null, null, "embed-only", "generate", "{}", null, 0, .{}));

    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/test-connection-secrets-{d}.json", .{platform_time.monotonicNs()});
    defer alloc.free(store_path);
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    defer std.Io.Dir.cwd().deleteFile(io_impl.io(), store_path) catch {};

    var secret_store = try common_secrets.FileStore.init(alloc, store_path);
    defer secret_store.deinit();
    var stored = try secret_store.put(alloc, "openai.api_key", "resolved-key");
    defer stored.deinit(alloc);

    const resolved = (try resolveInferenceApiKey(alloc, &secret_store, "${secret:openai.api_key}")).?;
    defer alloc.free(resolved);
    try std.testing.expectEqualStrings("resolved-key", resolved);
}

test "httpx inference connection sends fixed headers on remote invocation and discovery" {
    const Check = struct {
        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("search", req.header("x-billing-team") orelse return error.MissingTestHeader);
            try std.testing.expectEqualStrings("Bearer provider-key", req.header("authorization") orelse return error.MissingTestHeader);
        }
    };
    const alloc = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    var upstream = try httpx.TestServer.start(alloc, io_impl.io(), &.{
        .{ .method = .GET, .path = "/ai/v1/models", .assert_request = Check.request, .respond = .{ .body = "{}" } },
        .{ .method = .POST, .path = "/ai/v1/generate", .assert_request = Check.request, .respond = .{ .body = "{}" } },
    });
    defer upstream.deinit();
    const raw = try std.fmt.allocPrint(alloc,
        \\{{"connections":{{"gateway":{{"kind":"inference","capabilities":["models.generate"],"inference":{{"provider":"antfly","url":"{s}","api_key":"provider-key","headers":{{"X-Billing-Team":"search"}}}}}}}}}}
    , .{upstream.baseUrl()});
    defer alloc.free(raw);
    var config = try common_config.Config.parseFromSlice(alloc, raw);
    defer config.deinit();
    const Client = struct {
        fn run(a: Allocator, io: std.Io, cfg: *const common_config.Config, failure: *?anyerror) void {
            invoke(a, io, cfg) catch |err| {
                failure.* = err;
            };
        }

        fn invoke(a: Allocator, io: std.Io, cfg: *const common_config.Config) !void {
            var client = httpx.Client.initWithConfig(a, io, .{ .keep_alive = false });
            defer client.deinit();
            const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
            var result = try invokeInferenceConnection(a, &client, cfg, null, null, "gateway", "generate", "{}", null, deadline, .{});
            defer result.deinit(a);
            try std.testing.expectEqual(@as(u16, 200), result.status);
            try std.testing.expectEqualStrings("{}", result.body);

            var discovery_arena = std.heap.ArenaAllocator.init(a);
            defer discovery_arena.deinit();
            const arena = discovery_arena.allocator();
            const inference = cfg.connections.get("gateway").?.inference.?;
            const instance = try instanceFromConnectionConfig(arena, "gateway", .antfly, inference, .empty);
            const outcomes = try resolveModels(arena, .{ .network_io = io }, null, .{}, &.{instance});
            try std.testing.expect(outcomes[0].?.ok);
        }
    };
    var failure: ?anyerror = null;
    const io = io_impl.io();
    var group = std.Io.Group.init;
    defer group.cancel(io);
    try group.concurrent(io, Client.run, .{ alloc, io, &config, &failure });
    try upstream.handleOne();
    try upstream.handleOne();
    try group.await(io);
    if (failure) |err| return err;
}

test "inference admission ownership uses explicit connection identity" {
    const LocalTarget = struct {
        fn invoke(context: *const inference_connection_abi.InvokeContext) callconv(.c) inference_connection_abi.Status {
            const alloc = context.allocator.asStd();
            const body = std.fmt.allocPrint(alloc, "{s}:{s}", .{
                context.operation.slice(),
                context.body.slice(),
            }) catch return inference_connection_abi.statusFromError(error.OutOfMemory);
            context.out_response.* = .{
                .status = 200,
                .body = .{ .ptr = body.ptr, .len = body.len },
            };
            return .ok;
        }
    };

    const alloc = std.testing.allocator;
    var local_context: u8 = 0;
    const local_target: LocalInferenceConnectionTarget = .{
        .capabilities = inference_connection_abi.Capability.streaming_response,
        .context = &local_context,
        .invoke = LocalTarget.invoke,
    };
    var cfg = try common_config.Config.parseFromSlice(alloc,
        \\{
        \\  "connections": {
        \\    "configured-loopback": {
        \\      "kind": "inference",
        \\      "capabilities": ["models.embed"],
        \\      "inference": { "provider": "antfly", "url": "http://127.0.0.1:8080/ai/v1" }
        \\    }
        \\  }
        \\}
    );
    defer cfg.deinit();

    // Even an exact URL match is an ordinary configured network boundary.
    try std.testing.expectEqual(
        InferenceAdmissionOwner.caller,
        try inferenceConnectionAdmissionOwner(&cfg, local_target, "configured-loopback", "embed"),
    );
    // Only the runtime-reserved identity transfers ownership to the local route.
    try std.testing.expectEqual(
        InferenceAdmissionOwner.target,
        try inferenceConnectionAdmissionOwner(null, local_target, common_config.local_inference_connection_id, "generate"),
    );

    var result = try invokeInferenceConnection(
        alloc,
        null,
        null,
        local_target,
        null,
        common_config.local_inference_connection_id,
        "generate",
        "{}",
        null,
        inferenceInvocationDeadlineNs(),
        .{},
    );
    defer result.deinit(alloc);
    try std.testing.expectEqual(@as(u16, 200), result.status);
    try std.testing.expectEqualStrings("generate:{}", result.body);
}

test "inference connection invocation forwards streaming and deadline through stable target ABI" {
    const LocalTarget = struct {
        invoked: bool = false,
        saw_deadline: bool = false,

        fn invoke(context: *const inference_connection_abi.InvokeContext) callconv(.c) inference_connection_abi.Status {
            const self: *@This() = @ptrCast(@alignCast(context.target_context));
            self.invoked = true;
            self.saw_deadline = context.deadline_ns != 0;
            const stream = context.stream;
            if (stream.start.?(stream.context, 200, runtime_http_abi.Bytes.init("text/event-stream; charset=utf-8"), .{}) != .ok or
                stream.write.?(stream.context, runtime_http_abi.Bytes.init("data: linked\n\n")) != .ok or
                stream.close.?(stream.context) != .ok)
            {
                return inference_connection_abi.statusFromError(error.Unavailable);
            }
            context.out_response.* = .{ .status = 200 };
            return .ok;
        }
    };
    const Stream = struct {
        bytes: [32]u8 = undefined,
        len: usize = 0,
        started: bool = false,
        closed: bool = false,

        fn start(raw: ?*anyopaque, status: u16, _: runtime_http_abi.Bytes, _: runtime_http_abi.HeaderList) callconv(.c) runtime_http_abi.CallbackStatus {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return .failed));
            self.started = status == 200;
            return .ok;
        }

        fn write(raw: ?*anyopaque, bytes: runtime_http_abi.Bytes) callconv(.c) runtime_http_abi.CallbackStatus {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return .failed));
            const value = bytes.slice();
            if (value.len > self.bytes.len - self.len) return .failed;
            @memcpy(self.bytes[self.len..][0..value.len], value);
            self.len += value.len;
            return .ok;
        }

        fn close(raw: ?*anyopaque) callconv(.c) runtime_http_abi.CallbackStatus {
            const self: *@This() = @ptrCast(@alignCast(raw orelse return .failed));
            self.closed = true;
            return .ok;
        }
    };

    const alloc = std.testing.allocator;
    var context = LocalTarget{};
    var stream = Stream{};
    const target: LocalInferenceConnectionTarget = .{
        .capabilities = inference_connection_abi.Capability.streaming_response,
        .context = &context,
        .invoke = LocalTarget.invoke,
    };
    var result = try invokeInferenceConnection(
        alloc,
        null,
        null,
        target,
        null,
        common_config.local_inference_connection_id,
        "generate",
        "{\"stream\":true}",
        null,
        inferenceInvocationDeadlineNs(),
        .{ .context = &stream, .start = Stream.start, .write = Stream.write, .close = Stream.close },
    );
    defer result.deinit(alloc);
    try std.testing.expect(context.invoked);
    try std.testing.expect(context.saw_deadline);
    try std.testing.expect(stream.started);
    try std.testing.expect(stream.closed);
    try std.testing.expectEqualStrings("data: linked\n\n", stream.bytes[0..stream.len]);
}

test "inference invocation remaining deadline rounds up and expires" {
    try std.testing.expectEqual(@as(u64, 1), try remainingInferenceInvocationMs(101, 100));
    try std.testing.expectEqual(@as(u64, 2), try remainingInferenceInvocationMs(std.time.ns_per_ms + 1, 0));
    try std.testing.expectError(error.Timeout, remainingInferenceInvocationMs(100, 100));
}

test "inference connection ABI reclaims partial responses on target failure" {
    const LocalTarget = struct {
        fn invoke(context: *const inference_connection_abi.InvokeContext) callconv(.c) inference_connection_abi.Status {
            const body = context.allocator.asStd().dupe(u8, "partial") catch
                return inference_connection_abi.statusFromError(error.OutOfMemory);
            context.out_response.* = .{
                .status = 500,
                .body = .{ .ptr = body.ptr, .len = body.len },
            };
            return inference_connection_abi.statusFromError(error.Timeout);
        }
    };

    var target_context: u8 = 0;
    const target: LocalInferenceConnectionTarget = .{
        .capabilities = inference_connection_abi.Capability.streaming_response,
        .context = &target_context,
        .invoke = LocalTarget.invoke,
    };
    try std.testing.expectError(error.Timeout, invokeInferenceConnection(
        std.testing.allocator,
        null,
        null,
        target,
        null,
        common_config.local_inference_connection_id,
        "embed",
        "{}",
        null,
        inferenceInvocationDeadlineNs(),
        .{},
    ));
}

test "inference connection ABI rejects malformed responses without dereferencing invalid ownership" {
    const LocalTarget = struct {
        fn invoke(context: *const inference_connection_abi.InvokeContext) callconv(.c) inference_connection_abi.Status {
            context.out_response.* = .{
                .status = 200,
                .body = .{ .ptr = null, .len = 8 },
            };
            return .ok;
        }
    };

    var target_context: u8 = 0;
    const target: LocalInferenceConnectionTarget = .{
        .capabilities = inference_connection_abi.Capability.streaming_response,
        .context = &target_context,
        .invoke = LocalTarget.invoke,
    };
    try std.testing.expectError(error.RuntimeBoundaryFailure, invokeInferenceConnection(
        std.testing.allocator,
        null,
        null,
        target,
        null,
        common_config.local_inference_connection_id,
        "embed",
        "{}",
        null,
        inferenceInvocationDeadlineNs(),
        .{},
    ));
}

test "inference connection URLs require an HTTP origin" {
    try std.testing.expect(common_config.validInferenceURL("https://platform.antfly.io/ai/v1"));
    try std.testing.expect(common_config.validInferenceURL("http://antfly-inference.default.svc:8080"));
    try std.testing.expect(!common_config.validInferenceURL("file:///etc/passwd"));
    try std.testing.expect(!common_config.validInferenceURL("https://platform.antfly.io/ai/v1?redirect=bad"));
}

test "build response reports mock connected and types filter" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "connections": {
        \\    "mocked": {
        \\      "kind": "inference",
        \\      "capabilities": ["models.generate", "models.embed"],
        \\      "inference": {
        \\        "provider": "mock",
        \\        "names": ["mocked"],
        \\        "configured_model_types": ["generator", "embedder"]
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try common_config.Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const response = try buildConnectionsResponse(arena, .{ .node_config = &cfg }, null, .{ .include_models = true });
    try std.testing.expectEqual(@as(usize, 1), response.connections.len);
    const connection = response.connections[0];
    try std.testing.expectEqualStrings("mocked", connection.name);
    try std.testing.expectEqual(ConnectionKind.inference, connection.kind);
    try std.testing.expectEqual(ConnectionStatus.connected, connection.status);
    try std.testing.expect(containsString(connection.capabilities, "models.generate"));
    try std.testing.expect(containsString(connection.inference.?.configured_model_types, "generator"));
    const models = connection.inference.?.models.?;
    try std.testing.expect(models.map.get("embedders") != null);
    try std.testing.expect(models.map.get("generators") != null);

    const filtered = try buildConnectionsResponse(arena, .{ .node_config = &cfg }, null, .{ .types_filter = "external_io" });
    try std.testing.expectEqual(@as(usize, 0), filtered.connections.len);

    const invalid = try buildConnectionsResponse(arena, .{ .node_config = &cfg }, null, .{ .types_filter = "object_store" });
    try std.testing.expectEqual(@as(usize, 0), invalid.connections.len);
}

test "build response reports configured external io connections" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "connections": {
        \\    "backups": {
        \\      "kind": "external_io",
        \\      "capabilities": ["objects.read", "objects.write", "backup.write", "restore.read"],
        \\      "external_io": {
        \\        "protocol": "s3",
        \\        "endpoint": "s3.amazonaws.com",
        \\        "buckets": ["antfly-prod"],
        \\        "prefix": "cluster-a/"
        \\      }
        \\    },
        \\    "docs-site": {
        \\      "kind": "external_io",
        \\      "capabilities": ["content.fetch", "indexing.use", "agents.use"],
        \\      "external_io": {
        \\        "protocol": "http",
        \\        "hosts": ["https://docs.example.com"]
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try common_config.Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const response = try buildConnectionsResponse(
        arena,
        .{ .node_config = &cfg },
        null,
        .{ .types_filter = "external_io" },
    );
    try std.testing.expectEqual(@as(usize, 2), response.connections.len);
    for (response.connections) |connection| {
        try std.testing.expectEqual(ConnectionKind.external_io, connection.kind);
        try std.testing.expect(connection.id.len > 0);
        try std.testing.expect(connection.external_io != null);
        try std.testing.expectEqual(ConnectionStatus.configured, connection.status);
    }

    const backups = response.connections[0];
    try std.testing.expectEqualStrings("backups", backups.id);
    try std.testing.expectEqual(ExternalIoProtocol.s3, backups.external_io.?.protocol);
    try std.testing.expect(containsString(backups.capabilities, "objects.read"));
    try std.testing.expect(containsString(backups.capabilities, "backup.write"));
    try std.testing.expectEqualStrings("antfly-prod", backups.external_io.?.buckets[0]);

    const docs_http = response.connections[1];
    try std.testing.expectEqualStrings("docs-site", docs_http.id);
    try std.testing.expectEqual(ExternalIoProtocol.http, docs_http.external_io.?.protocol);
    try std.testing.expect(containsString(docs_http.capabilities, "content.fetch"));
    try std.testing.expectEqualStrings("https://docs.example.com", docs_http.external_io.?.hosts[0]);

    const invalid_filter = try buildConnectionsResponse(
        arena,
        .{ .node_config = &cfg },
        null,
        .{ .types_filter = "object_store", .probe = false },
    );
    try std.testing.expectEqual(@as(usize, 0), invalid_filter.connections.len);
}

test "build response reports configured web search connections" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "connections": {
        \\    "agent-web": {
        \\      "display_name": "Agent web",
        \\      "kind": "web_search",
        \\      "provider": "exa",
        \\      "capabilities": ["web.search", "web.semantic_search", "web.fetch", "agents.use"],
        \\      "web_search": {
        \\        "max_results": 10,
        \\        "timeout_ms": 12000,
        \\        "safe_search": true,
        \\        "language": "en",
        \\        "region": "us",
        \\        "include_content": true,
        \\        "include_highlights": true,
        \\        "api_key": "test-only-key",
        \\        "include_domains": ["docs.example.com"]
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try common_config.Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    const response = try buildConnectionsResponse(
        arena,
        .{ .node_config = &cfg },
        null,
        .{ .types_filter = "web_search" },
    );
    try std.testing.expectEqual(@as(usize, 1), response.connections.len);
    const connection = response.connections[0];
    try std.testing.expectEqualStrings("agent-web", connection.id);
    try std.testing.expectEqualStrings("Agent web", connection.display_name.?);
    try std.testing.expectEqual(ConnectionKind.web_search, connection.kind);
    try std.testing.expectEqualStrings("exa", connection.provider.?);
    try std.testing.expectEqual(ConnectionStatus.configured, connection.status);
    try std.testing.expect(containsString(connection.capabilities, "web.search"));
    try std.testing.expect(containsString(connection.capabilities, "agents.use"));
    try std.testing.expectEqual(@as(?u32, 10), connection.web_search.?.max_results);
    try std.testing.expectEqual(@as(?u32, 12000), connection.web_search.?.timeout_ms);
    try std.testing.expectEqual(true, connection.web_search.?.safe_search.?);
    try std.testing.expectEqualStrings("en", connection.web_search.?.language.?);
    try std.testing.expectEqualStrings("us", connection.web_search.?.region.?);
    try std.testing.expectEqual(true, connection.web_search.?.include_content.?);
    try std.testing.expectEqual(true, connection.web_search.?.include_highlights.?);
    try std.testing.expectEqualStrings("docs.example.com", connection.web_search.?.include_domains[0]);
    try std.testing.expectEqual(true, connection.web_search.?.configured.?);
}

test "build response includes cdc replication sources with generic cdc kind" {
    const alloc = std.testing.allocator;
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();

    const raw =
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:7001"
        \\    }
        \\  },
        \\  "connections": {
        \\    "users-pg": {
        \\      "kind": "cdc",
        \\      "capabilities": ["cdc.read_stream"],
        \\      "cdc": {
        \\        "provider": "postgres",
        \\        "dsn": "postgres://example",
        \\        "table_name": "users",
        \\        "source_ordinal": 0,
        \\        "external_table": "public.users",
        \\        "slot_name": "slot_cfg",
        \\        "publication_name": "pub_cfg"
        \\      }
        \\    }
        \\  },
        \\  "replication_factor": 1,
        \\  "default_shards_per_table": 1,
        \\  "max_shard_size_bytes": 1024,
        \\  "max_shards_per_table": 4
        \\}
    ;
    var cfg = try common_config.Config.parseFromSlice(alloc, raw);
    defer cfg.deinit();

    var tables = [_]table_manager.TableRecord{.{
        .table_id = 7,
        .name = "users",
    }};
    var statuses = [_]table_manager.ReplicationSourceStatusRecord{.{
        .table_id = 7,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "public.users",
        .slot_name = "slot_live",
        .publication_name = "pub_live",
        .phase = "streaming",
        .lag_records = 2,
        .lag_millis = 34,
        .last_success_at_ms = 1000,
        .updated_at_ms = 1100,
    }};
    var snapshot = metadata_api.AdminSnapshot{
        .status = undefined,
        .tables = tables[0..],
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
        .replication_source_statuses = statuses[0..],
    };

    const response = try buildConnectionsResponse(arena, .{ .node_config = &cfg, .snapshot = &snapshot }, null, .{ .types_filter = "cdc" });
    try std.testing.expectEqual(@as(usize, 1), response.connections.len);
    const connection = response.connections[0];
    try std.testing.expectEqualStrings("users-pg", connection.id);
    try std.testing.expectEqual(ConnectionKind.cdc, connection.kind);
    try std.testing.expectEqual(ConnectionStatus.connected, connection.status);
    try std.testing.expect(containsString(connection.capabilities, "cdc.read_stream"));
    try std.testing.expectEqualStrings("postgres", connection.cdc.?.provider);
    try std.testing.expectEqualStrings("users", connection.cdc.?.table_name);
    try std.testing.expectEqualStrings("public.users", connection.cdc.?.external_table.?);
    try std.testing.expectEqualStrings("slot_live", connection.cdc.?.slot_name.?);
    try std.testing.expectEqual(@as(u64, 34), connection.cdc.?.lag_millis.?);
}

test "include param parsing" {
    try std.testing.expect(includeHasModels("models"));
    try std.testing.expect(includeHasModels("models, other"));
    try std.testing.expect(includeHasModels(" other ,models"));
    try std.testing.expect(!includeHasModels(null));
    try std.testing.expect(!includeHasModels(""));
    try std.testing.expect(!includeHasModels("modeling"));
    try std.testing.expect(includeHasStatus("status"));
    try std.testing.expect(includeHasStatus("models, status"));
    try std.testing.expect(!includeHasStatus(null));
    try std.testing.expect(!includeHasStatus("statuses"));
}

test "httpx inference gateway transcription API bases retain explicit mount paths" {
    const a = std.testing.allocator;
    const Case = struct { url: []const u8, preserve: bool, expected: []const u8 };
    for ([_]Case{
        .{ .url = "https://runtime", .preserve = true, .expected = "https://runtime/ai/v1" },
        .{ .url = "https://runtime/ai/v1/", .preserve = true, .expected = "https://runtime/ai/v1" },
        .{ .url = "https://runtime/custom/api/", .preserve = true, .expected = "https://runtime/custom/api" },
        .{ .url = "https://runtime/custom", .preserve = false, .expected = "https://runtime/custom/ai/v1" },
    }) |case| {
        const base = try inferenceApiBaseAlloc(a, .{ .url = case.url, .api_key = null, .preserve_api_path = case.preserve });
        defer a.free(base);
        try std.testing.expectEqualStrings(case.expected, base);
    }
}

test "httpx inference gateway discovery lock waits honor caller lifetime without poisoning cache" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var cache = Cache.init(std.testing.allocator);
    defer cache.deinit();
    const lock = cache.keyLock("deadline-test");
    try lock.lock(io);
    defer lock.unlock(io);
    var job: ModelsJob = .{
        .ep = .{ .provider = .mock },
        .timeout_ms = 5000,
        .arena_state = std.heap.ArenaAllocator.init(std.testing.allocator),
        .cache = &cache,
        .cache_key = "deadline-test",
        .io = io,
        .request_context = .{ .io = io, .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_ms },
    };
    defer job.arena_state.deinit();
    try std.testing.expectError(error.Timeout, job.runControlled());
    try std.testing.expectEqual(@as(usize, 0), cache.entries.count());
    job.request_context.?.deadline_ns = null;
    job.request_context.?.cancellation = .{ .ptr = &job, .is_cancelled_fn = struct {
        fn cancelled(_: *const anyopaque) bool {
            return true;
        }
    }.cancelled };
    try std.testing.expectError(error.Cancelled, job.runControlled());
    try std.testing.expectEqual(@as(usize, 0), cache.entries.count());
    // Vertex performs credential discovery before its model GET. The shared
    // cancellation must reach that phase too, before reading credentials.
    var cancelled = std.atomic.Value(bool).init(true);
    var client = httpx.Client.initWithConfig(std.testing.allocator, io, .{ .request_cancellation = httpx.CancellationToken.fromAtomic(&cancelled) });
    defer client.deinit();
    try std.testing.expectError(error.Cancelled, list_models.listModels(std.testing.allocator, &client, .{
        .provider = .vertex,
        .project_id = "test-project",
        .credentials_path = "/missing/discovery-credentials.json",
    }, 5000));
}

test "httpx inference gateway native decision inventory retains its task independently of classifiers" {
    var result = try list_models.parseAntflyModels(std.testing.allocator,
        \\{"deciders":{"shared":{}},"classifiers":{"shared":{}},"embedders":{"embedding":{"dimensions":32}}}
    );
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 3), result.models.len);
    var deciders: usize = 0;
    var classifiers: usize = 0;
    for (result.models) |model| {
        if (model.kind == .decider) {
            try std.testing.expectEqualStrings("deciders", model.kind.groupKey());
            try std.testing.expectEqualStrings("shared", model.name);
            deciders += 1;
        }
        if (model.kind == .classifier) classifiers += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), deciders);
    try std.testing.expectEqual(@as(usize, 1), classifiers);
}

test "httpx inference gateway remote dimension metadata cannot overflow its public type" {
    var result = try list_models.parseAntflyModels(std.testing.allocator,
        \\{"embedders":{"valid":{"dimensions":32},"max":{"dimensions":4294967295},"overflow":{"dimensions":4294967296},"huge":{"dimensions":9223372036854775807},"zero":{"dimensions":0},"negative":{"dimensions":-1}}}
    );
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 6), result.models.len);
    for (result.models) |model| {
        if (std.mem.eql(u8, model.name, "valid")) {
            try std.testing.expectEqual(@as(?u32, 32), model.dimensions);
        } else if (std.mem.eql(u8, model.name, "max")) {
            try std.testing.expectEqual(@as(?u32, std.math.maxInt(u32)), model.dimensions);
        } else try std.testing.expectEqual(@as(?u32, null), model.dimensions);
    }
}

test "httpx inference gateway discovers remote chains synthesis and data only task roles" {
    var result = try list_models.parseAntflyModels(std.testing.allocator,
        \\{"chains":{"chains/fallback":{}},"synthesizers":{"synthesizers/voice":{}},
        \\ "data":[{"id":"chains/fallback","task":"generate"},
        \\ {"id":"synthesizers/voice","task":"synthesize"},
        \\ {"id":"multi","tasks":["generate","embed"]}]}
    );
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 4), result.models.len);
    try std.testing.expectEqualStrings("chains", result.models[0].kind.groupKey());
    try std.testing.expectEqualStrings("synthesizers", result.models[1].kind.groupKey());
    try std.testing.expectEqualStrings("generators", result.models[2].kind.groupKey());
    try std.testing.expectEqualStrings("embedders", result.models[3].kind.groupKey());
}

test "httpx inference gateway reader aliases scope remote credentials and admission" {
    const a = std.testing.allocator;
    var cfg = try common_config.Config.parseFromSlice(a, "{\"inference\":{\"api_url\":\"https://runtime\",\"api_key\":\"default-token\"}}");
    defer cfg.deinit();
    try cfg.readers.registerConfig("inherited", .{ .provider = .antfly, .model = "agent" });
    try cfg.readers.registerConfig("remote", .{ .provider = .antfly, .model = "agent", .api_url = "https://remote/custom/api", .api_key = "reader-token", .capability_token = "lease", .capability_revision = "revision" });
    const inherited = try resolveInferenceConnection(&cfg, null, "readers/inherited", "read");
    try std.testing.expectEqualStrings("default-token", inherited.remote.api_key.?);
    const explicit = try resolveInferenceConnection(&cfg, null, "readers/remote", "read");
    try std.testing.expectEqualStrings("reader-token", explicit.remote.api_key.?);
    try std.testing.expect(explicit.remote.preserve_api_path);
    try std.testing.expectEqualStrings("lease", explicit.remote.capability_token.?);
    try std.testing.expectEqualStrings("revision", explicit.remote.capability_revision.?);
    try std.testing.expectEqual(InferenceAdmissionOwner.caller, try inferenceConnectionAdmissionOwner(&cfg, null, "readers/remote", "read"));
    try std.testing.expectError(error.UnsupportedInferenceOperation, resolveInferenceConnection(&cfg, null, "readers/remote", "generate"));
}

test "httpx inference connection reading replaces one-shot transcription" {
    try std.testing.expectEqualStrings("models.read", inferenceCapability("read").?);
    try std.testing.expect(inferenceCapability("transcribe") == null);
    try std.testing.expectEqualStrings("models.transcribe", inferenceCapability("dictate").?);
    try std.testing.expectEqualStrings("models.transcribe", inferenceCapability("transcription/sessions").?);
}

test "httpx inference gateway generator read aliases retain endpoint credentials and admission" {
    const Local = struct {
        fn invoke(_: *const inference_connection_abi.InvokeContext) callconv(.c) inference_connection_abi.Status {
            return .ok;
        }
    };
    const a = std.testing.allocator;
    var cfg = try common_config.Config.parseFromSlice(a, "{\"inference\":{\"api_url\":\"https://runtime\",\"api_key\":\"default-token\"}}");
    defer cfg.deinit();
    try cfg.registry.registerGeneratorConfig("inherited", .{ .provider = .antfly, .model = "gemma", .url = "" });
    try cfg.registry.registerGeneratorConfig("remote", .{ .provider = .antfly, .model = "gemma", .url = "https://remote/custom/ai/v1", .api_key = "generator-token" });
    try cfg.registry.registerGeneratorConfig("unkeyed", .{ .provider = .antfly, .model = "gemma", .url = "https://unkeyed/ai/v1" });
    var marker: u8 = 0;
    const local: LocalInferenceConnectionTarget = .{ .capabilities = 0, .context = &marker, .invoke = Local.invoke };
    try std.testing.expectEqual(InferenceAdmissionOwner.target, try inferenceConnectionAdmissionOwner(&cfg, local, "generators/inherited", "read"));
    const inherited = try resolveInferenceConnection(&cfg, null, "generators/inherited", "read");
    try std.testing.expectEqualStrings("default-token", inherited.remote.api_key.?);
    const remote = try resolveInferenceConnection(&cfg, local, "generators/remote", "read");
    try std.testing.expectEqualStrings("https://remote/custom/ai/v1", remote.remote.url);
    try std.testing.expectEqualStrings("generator-token", remote.remote.api_key.?);
    try std.testing.expect(remote.remote.preserve_api_path);
    try std.testing.expectEqual(InferenceAdmissionOwner.caller, try inferenceConnectionAdmissionOwner(&cfg, local, "generators/remote", "read"));
    try std.testing.expect((try resolveInferenceConnection(&cfg, local, "generators/unkeyed", "read")).remote.api_key == null);
}
