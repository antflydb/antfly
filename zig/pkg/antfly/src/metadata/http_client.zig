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
const record_reader = @import("antfly-json").records;
const record_json = @import("antfly-json").internal;
const runtime_status_protocol = @import("runtime_status_protocol.zig");
const snapshot_transfer = @import("snapshot_transfer.zig");
const store_report_update = @import("store_report_update.zig");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const ant_json = @import("antfly-json");
const platform_time = @import("antfly_platform").time;
const tables_api = @import("../api/tables.zig");
const raft_mutation_forwarding = @import("../api/raft_mutation_forwarding.zig");
const internal_service_auth = @import("../api/internal_service_auth.zig");
const extension_domain = @import("../extensions/mod.zig");
const metadata_api = @import("api.zig");
const metadata_reconciler = @import("reconciler.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_transition_state = @import("transition_state.zig");
const topology_protocol = @import("topology_protocol.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const raft_routes = @import("../raft/transport/routes.zig");
const http_common = @import("antfly_local_sources").common_http_http_common;
const write_outcome = @import("../replication/write_outcome.zig");
const routes = @import("http_routes.zig");

const max_snapshot_admission_retries: usize = 8;
const max_transport_retries: usize = 1;
const max_metadata_not_leader_retries: usize = 2;
const default_request_timeout_ms: u32 = 5_000;

// The transport clock includes dispatch and response delivery. Give the
// owner a shorter clock so a preflight timeout can still be returned with
// its non-admission witness. Preserve positive sub-10ms budgets.
fn lifecycleOwnerBudget(transport_ms: u32) u32 {
    return transport_ms - @min(250, transport_ms / 10);
}

var lifecycle_delivery_diagnostics: @import("antfly_local_sources").api_bounded_diagnostic_gate.Gate = .{};
// The server's read-index barrier is bounded at five seconds. A full catalog
// snapshot can still require meaningful clone/serialization time, so keep the
// transport ceiling larger while the caller's shared budget remains the hard
// end-to-end bound.
const linearizable_snapshot_request_timeout_ms: u32 = 10_000;
const default_mutation_authority_retry_delay_ns: u64 = 100 * std.time.ns_per_ms;
const max_mutation_authority_retry_delay_ns: u64 = std.time.ns_per_s;
const mutation_authority_retry_cancellation_slice_ns: u64 = 10 * std.time.ns_per_ms;

const RetryPolicy = enum {
    /// Preserve the metadata client's existing retry behavior.
    replay_safe,
    /// Retry only failures that prove the server did not admit the mutation.
    at_most_once,
    /// Repeat the same expected/replacement pair after a definite loss.
    pinned_table_definition,
};

/// One monotonic budget shared by every transport and not-leader retry in a
/// logical metadata operation. The cancellation pointer is borrowed only by
/// synchronous request execution.
pub const RequestBudget = struct {
    deadline_ns: u64,
    cancellation: ?*const http_common.RequestCancellation = null,
    /// Clock and sleep authority for this deadline. Deterministic callers must
    /// supply the same borrowed `std.Io` that created `deadline_ns`; native
    /// callers retain the platform-clock fallback for compatibility.
    io: ?std.Io = null,

    pub fn nowNs(self: RequestBudget) u64 {
        const io = self.io orelse return platform_time.monotonicNs();
        return @intCast(@max(0, std.Io.Clock.now(.awake, io).nanoseconds));
    }

    pub fn sleepNs(self: RequestBudget, duration_ns: u64) !void {
        const io = self.io orelse {
            platform_time.sleepNs(duration_ns);
            return;
        };
        try io.sleep(.fromNanoseconds(duration_ns), .awake);
    }
};

// The owner can renew or reject an admission at synchronous handoffs.
// Transport polls alone cannot observe a fallible authorization check.
fn checkRequestCancellation(signal: *const http_common.RequestCancellation) !void {
    signal.token().check() catch |err| switch (err) {
        error.Canceled => return error.Cancelled,
        else => return err,
    };
}

fn ensureRequestBudget(budget: ?RequestBudget) !void {
    if (budget) |value| {
        if (value.cancellation) |signal| try checkRequestCancellation(signal);
        if (value.nowNs() >= value.deadline_ns) return error.Timeout;
    }
}

fn ensureRoutingBudget(budget: ?RequestBudget) !void {
    ensureRequestBudget(budget) catch |err| switch (err) {
        error.Timeout => return error.CatalogRoutingSnapshotTimeout,
        else => return err,
    };
}

fn isUriUnreserved(ch: u8) bool {
    return (ch >= 'A' and ch <= 'Z') or
        (ch >= 'a' and ch <= 'z') or
        (ch >= '0' and ch <= '9') or
        ch == '-' or ch == '.' or ch == '_' or ch == '~';
}

pub fn percentEncodePathComponent(alloc: std.mem.Allocator, value: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    for (value) |ch| {
        if (isUriUnreserved(ch)) {
            try out.append(alloc, ch);
        } else {
            var buf: [3]u8 = undefined;
            const encoded = try std.fmt.bufPrint(&buf, "%{X:0>2}", .{ch});
            try out.appendSlice(alloc, encoded);
        }
    }
    return try out.toOwnedSlice(alloc);
}

pub const ActiveTransitionsResponse = struct {
    split: []metadata_transition_state.SplitTransitionRecord,
    merge: []metadata_transition_state.MergeTransitionRecord,
};

pub const MetadataHttpClient = struct {
    alloc: std.mem.Allocator,
    executor: http_common.RequestExecutor,
    internal_service: ?internal_service_auth.Config = null,
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,
    /// Scoped to one direct delivery. Discovery and all candidate voters
    /// share the routing layer's absolute deadline.
    table_mutation_budget: ?RequestBudget = null,

    // Issue and recheck catalog grants on the same clock as the
    // authenticated transport, including borrowed simulation executors.
    fn settingGrantSeconds(self: *const MetadataHttpClient) i64 {
        const now = self.executor.realtimeNs() orelse platform_time.realtimeNs();
        return @intCast(@divFloor(now, std.time.ns_per_s));
    }

    pub fn withSettingAuthority(self: *MetadataHttpClient, secret: ?[]const u8, issuer: ?[]const u8) *MetadataHttpClient {
        self.setting_authority_secret = secret;
        self.setting_authority_issuer = issuer;
        return self;
    }

    pub fn init(alloc: std.mem.Allocator, executor: http_common.RequestExecutor) MetadataHttpClient {
        return .{
            .alloc = alloc,
            .executor = executor,
        };
    }

    pub fn withInternalServiceAuth(
        self: *MetadataHttpClient,
        secret: ?[]const u8,
        issuer: ?[]const u8,
    ) *MetadataHttpClient {
        self.internal_service = if (secret) |value|
            if (value.len > 0) .{
                .secret = value,
                .issuer = issuer orelse "antfly-node",
            } else null
        else
            null;
        return self;
    }

    pub fn fetchStatus(self: *MetadataHttpClient, base_uri: []const u8) !metadata_api.MetadataStatus {
        return try self.getJsonValue(metadata_api.MetadataStatus, base_uri, routes.Routes.status);
    }

    pub fn fetchStatusWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: RequestBudget,
    ) !metadata_api.MetadataStatus {
        return try self.getJsonValueWithBudget(metadata_api.MetadataStatus, base_uri, routes.Routes.status, budget);
    }

    /// Leader discovery needs only identity and live Raft topology. The full
    /// diagnostic status walks the projected catalog and can exhaust a short
    /// discovery slice even while the leader is available for mutations.
    pub fn fetchMutationTopologyWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: RequestBudget,
    ) !metadata_api.MetadataRuntimeTopology {
        const uri = try join(self.alloc, base_uri, routes.Routes.runtime_topology);
        defer self.alloc.free(uri);
        var response = try self.executeWithRetryBudget(.{
            .method = .GET,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        defer response.deinit(self.alloc);
        // Older peers can still participate. Parse only routing fields and
        // retain the original absolute deadline across the compatibility read.
        if (response.status == 404 or response.status == 405) {
            return self.getJsonValueWithBudget(metadata_api.MetadataRuntimeTopology, base_uri, routes.Routes.status, budget);
        }
        if (response.status < 200 or response.status >= 300) return error.UnexpectedHttpStatus;
        const topology = try record_json.parseFromSlice(metadata_api.MetadataRuntimeTopology, self.alloc, response.body, .{ .ignore_unknown_fields = true });
        defer topology.deinit();
        try ensureRequestBudget(budget);
        return metadata_api.stabilizeMetadataRuntimeTopology(topology.value);
    }

    pub fn fetchTableTopologyProtocolStatusWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: RequestBudget,
    ) !metadata_api.TableTopologyProtocolStatus {
        return try self.getJsonValueWithBudget(
            metadata_api.TableTopologyProtocolStatus,
            base_uri,
            routes.Routes.status,
            budget,
        );
    }

    pub fn fetchHead(self: *MetadataHttpClient, base_uri: []const u8) !metadata_api.MetadataHead {
        return try self.fetchHeadWithBudget(base_uri, null);
    }

    pub fn fetchCapabilities(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !metadata_api.MetadataCapabilities {
        const uri = try join(self.alloc, base_uri, routes.Routes.capabilities);
        defer self.alloc.free(uri);
        var resp = try self.executeWithRetryBudget(.{
            .method = .GET,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 404 or resp.status == 405) return error.UnsupportedOperation;
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        const capabilities = try record_json.parseFromSliceLeaky(metadata_api.MetadataCapabilities, self.alloc, resp.body, .{ .ignore_unknown_fields = true });
        try ensureRequestBudget(budget);
        return capabilities;
    }

    pub fn fetchHeadWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !metadata_api.MetadataHead {
        return try self.getJsonValueWithBudget(metadata_api.MetadataHead, base_uri, routes.Routes.head, budget);
    }

    pub fn fetchLinearizableHead(self: *MetadataHttpClient, base_uri: []const u8) !metadata_api.MetadataHead {
        var parsed = try self.requestJsonWithBody(
            metadata_api.MetadataHead,
            base_uri,
            .POST,
            routes.Routes.internal_linearizable_head,
            "{}",
            null,
            null,
            null,
        );
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn fetchLinearizableSnapshot(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.AdminSnapshot) {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_linearizable_snapshot);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetryBudget(.{
            .method = .POST,
            .uri = uri,
            .body = "{}",
            .content_type = "application/json",
            .timeout_ms = linearizable_snapshot_request_timeout_ms,
        }, budget);
        defer resp.deinit(self.alloc);
        // Unknown internal routes are the capability signal during a rolling
        // upgrade. Treat both common server spellings as unsupported.
        try requireSnapshotAccess(resp.status);
        if (resp.status == 404 or resp.status == 405) return error.UnsupportedOperation;
        try mapStatus(resp.status, null, null, null);
        var parsed = try parseJson(metadata_api.AdminSnapshot, self.alloc, resp.body);
        errdefer parsed.deinit();
        try ensureRequestBudget(budget);
        return parsed;
    }

    pub fn fetchSnapshot(self: *MetadataHttpClient, base_uri: []const u8) !std.json.Parsed(metadata_api.AdminSnapshot) {
        return try self.fetchSnapshotWithBudget(base_uri, null);
    }

    pub fn fetchPagedSnapshot(self: *MetadataHttpClient, base_uri: []const u8, control: bool, linearizable: bool, budget: ?RequestBudget) !std.json.Parsed(metadata_api.AdminSnapshot) {
        return self.fetchPagedSnapshotAt(base_uri, control, linearizable, budget, snapshot_transfer.path) catch |err| switch (err) {
            // v0.2.x has the original snapshot routes, not retained transfers.
            // Preserve the caller's proof and budget on this read-only fallback.
            error.UnsupportedOperation => if (linearizable) self.fetchLinearizableSnapshot(base_uri, budget) else self.fetchSnapshotWithBudget(base_uri, budget),
            else => return err,
        };
    }

    pub fn fetchPagedPeerSnapshot(self: *MetadataHttpClient, base_uri: []const u8, budget: ?RequestBudget) !std.json.Parsed(metadata_api.AdminSnapshot) {
        return self.fetchPagedSnapshotAt(base_uri, true, false, budget, snapshot_transfer.peer_path);
    }

    pub fn fetchPagedPlanningSnapshot(self: *MetadataHttpClient, base_uri: []const u8, budget: ?RequestBudget) !std.json.Parsed(metadata_api.AdminSnapshot) {
        return self.fetchPagedSnapshotAt(base_uri, true, false, budget, snapshot_transfer.planning_path);
    }

    fn fetchPagedSnapshotAt(self: *MetadataHttpClient, base_uri: []const u8, control: bool, linearizable: bool, budget: ?RequestBudget, path: []const u8) !std.json.Parsed(metadata_api.AdminSnapshot) {
        var request: snapshot_transfer.Request = .{ .control = control, .linearizable = linearizable };
        var snapshot = self.receiveSnapshotPages(base_uri, &request, budget, path) catch |err| {
            // A retained token already proves capability. Losing the route
            // mid-transfer cannot authorize an unpaged read at another cut.
            if (err == error.UnsupportedOperation and request.token != 0) return error.CatalogGenerationChanged;
            return err;
        };
        errdefer snapshot.deinit();
        // Token release deliberately has its own cleanup budget. The caller
        // must still be active after decoding and that final synchronous RPC.
        try ensureRequestBudget(budget);
        return snapshot;
    }

    fn requireSnapshotAccess(status: u16) !void {
        if (status == 401 or status == 403) return error.Forbidden;
    }

    fn snapshotPageHeader(comptime T: type, response: http_common.HttpResponse, name: []const u8) !T {
        const field = (response.singleHeader(name) catch return error.InvalidResponse) orelse return error.InvalidResponse;
        for (field) |byte| if (!std.ascii.isDigit(byte)) return error.InvalidResponse;
        return std.fmt.parseInt(T, field, 10) catch return error.InvalidResponse;
    }

    fn receiveSnapshotPages(self: *MetadataHttpClient, base_uri: []const u8, request: *snapshot_transfer.Request, budget: ?RequestBudget, path: []const u8) !std.json.Parsed(metadata_api.AdminSnapshot) {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        defer if (request.token != 0) {
            request.release = true;
            const body = record_json.valueAlloc(self.alloc, request.*, .{}) catch null;
            if (body) |bytes| {
                defer self.alloc.free(bytes);
                // Releasing a retained transfer is cleanup, not a continuation of
                // its caller. Cancellation or expiry must not strand capacity
                // for the server's entire transfer TTL.
                var cleanup_budget: RequestBudget = .{ .deadline_ns = 0, .io = if (budget) |value| value.io else null };
                cleanup_budget.deadline_ns = cleanup_budget.nowNs() +| std.time.ns_per_s;
                var response = self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = bytes, .content_type = "application/json", .timeout_ms = 1000 }, cleanup_budget) catch null;
                if (response) |*value| value.deinit(self.alloc);
            }
        };
        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(self.alloc);
        var total: ?usize = null;
        var admission_retries: usize = 0;
        while (true) {
            const body = try record_json.valueAlloc(self.alloc, request.*, .{});
            defer self.alloc.free(body);
            const headers = [_]http_common.RequestHeader{.{
                .name = runtime_status_protocol.snapshot_profile_header,
                .value = std.fmt.comptimePrint("{d}", .{runtime_status_protocol.current_record_version}),
            }};
            var response = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .headers = &headers, .timeout_ms = default_request_timeout_ms, .max_response_bytes = snapshot_transfer.page_bytes }, budget);
            defer response.deinit(self.alloc);
            try requireSnapshotAccess(response.status);
            if (response.status == 413) return error.ResourceRequestTooLarge;
            if (response.status == 503 and response.header(http_common.metadata_not_leader_header) == null) {
                // Capture admission is replay-safe: no token has been issued.
                // Keep one finite retry allowance and the original deadline.
                if (request.token != 0 or admission_retries >= max_snapshot_admission_retries)
                    return error.ResourceTemporarilyUnavailable;
                admission_retries += 1;
                try waitBeforeMetadataMutationRetry(metadataAuthorityRetryDelayNs(response), budget, if (budget) |value| value.cancellation else null);
                continue;
            }
            try mapResponseStatus(response, error.InvalidRequest, error.UnsupportedOperation, error.CatalogGenerationChanged);
            const token = try snapshotPageHeader(u64, response, "X-Antfly-Snapshot-Token");
            if (token == 0 or (request.token != 0 and request.token != token)) return error.InvalidResponse;
            // The server already owns a retained view. Arm cleanup before
            // parsing the rest of the first page, and never replace the
            // original token on a conflicting continuation.
            request.token = token;
            try ensureRequestBudget(budget);
            const size = try snapshotPageHeader(usize, response, "X-Antfly-Snapshot-Bytes");
            // The server can select its diagnostic lane for a catalog
            // without a control view. The retained token names the lane.
            const limit: usize = if (token & 1 == 0) snapshot_transfer.control_snapshot_bytes else snapshot_transfer.max_snapshot_bytes;
            if ((total != null and total.? != size) or size > limit or response.body.len > snapshot_transfer.page_bytes or response.body.len == 0 or bytes.items.len + response.body.len > size) return error.InvalidResponse;
            total = size;
            try bytes.appendSlice(self.alloc, response.body);
            if (bytes.items.len == size) return parseJson(metadata_api.AdminSnapshot, self.alloc, bytes.items);
            request.offset = bytes.items.len;
        }
    }

    pub fn fetchSnapshotWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.AdminSnapshot) {
        return try self.getJsonWithBudget(metadata_api.AdminSnapshot, base_uri, routes.Routes.admin_snapshot, budget);
    }

    pub fn fetchProvisioningSnapshot(self: *MetadataHttpClient, base_uri: []const u8, node_id: u64, budget: ?RequestBudget) !std.json.Parsed(@import("restore_staging.zig").ProvisioningSnapshot) {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_provisioning_snapshot);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, @import("restore_staging.zig").ProvisioningRequest{ .node_id = node_id }, .{});
        defer self.alloc.free(body);
        var resp = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .timeout_ms = linearizable_snapshot_request_timeout_ms }, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 404 or resp.status == 405 or resp.status == 501) return error.UnsupportedOperation;
        try mapStatus(resp.status, null, null, null);
        if (resp.body.len > 64 * 1024 * 1024) return error.InvalidRestoreStaging;
        var result = try parseJson(@import("restore_staging.zig").ProvisioningSnapshot, self.alloc, resp.body);
        errdefer result.deinit();
        if (result.value.node_id != node_id) return error.InvalidRestoreStaging;
        try ensureRequestBudget(budget);
        return result;
    }

    pub fn fetchRestoreStagingAuthority(self: *MetadataHttpClient, base_uri: []const u8, request: @import("restore_staging.zig").AuthorityRequest, budget: ?RequestBudget) !std.json.Parsed(@import("restore_staging.zig").AuthorityResponse) {
        const staging = @import("restore_staging.zig");
        try request.validate();
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_restore_staging_authority);
        defer self.alloc.free(uri);
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        const max_bytes: usize = if (request.include_plan) staging.max_encoded_bytes * 2 + 4096 else 4096;
        var resp = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .timeout_ms = linearizable_snapshot_request_timeout_ms, .max_response_bytes = max_bytes }, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 404 or resp.status == 405 or resp.status == 501) return error.UnsupportedOperation;
        if (resp.status == 403) return error.RestoreStagingScopeChanged;
        try mapStatus(resp.status, null, null, null);
        // A full immutable plan is fetched only on a cold owner descriptor.
        // Compact progress/receipt reads cannot grow with the restored corpus.
        if (resp.body.len > max_bytes) return error.InvalidRestoreStaging;
        var result = try parseJson(staging.AuthorityResponse, self.alloc, resp.body);
        errdefer result.deinit();
        try result.value.validate(request);
        try ensureRequestBudget(budget);
        return result;
    }

    pub fn fetchRoutingSnapshotWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        return try self.fetchRoutingSnapshotAt(
            base_uri,
            .GET,
            routes.Routes.routing_snapshot,
            null,
            budget,
        );
    }

    pub fn fetchLinearizableRoutingSnapshot(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        return try self.fetchRoutingSnapshotAt(
            base_uri,
            .POST,
            routes.Routes.internal_linearizable_routing_snapshot,
            null,
            budget,
        );
    }

    pub fn fetchTableRoutingSnapshot(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        return try self.fetchTableRoutingSnapshotAt(
            base_uri,
            table_name,
            routes.Routes.internal_table_routing_snapshot,
            budget,
        );
    }

    pub fn fetchLinearizableTableRoutingSnapshot(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        return try self.fetchTableRoutingSnapshotAt(
            base_uri,
            table_name,
            routes.Routes.internal_linearizable_table_routing_snapshot,
            budget,
        );
    }

    fn fetchTableRoutingSnapshotAt(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        path: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        const body = try record_json.valueAlloc(self.alloc, metadata_api.CatalogTableRoutingSnapshotRequest{
            .table_name = table_name,
        }, .{});
        defer self.alloc.free(body);
        return try self.fetchRoutingSnapshotAt(base_uri, .POST, path, body, budget);
    }

    pub fn fetchRoutingToken(self: *MetadataHttpClient, base_uri: []const u8, budget: ?RequestBudget) !std.json.Parsed(metadata_api.CatalogRoutingChangeToken) {
        return self.fetchCatalogReadAt(metadata_api.CatalogRoutingChangeToken, base_uri, .POST, routes.Routes.internal_routing_token, "{}", budget) catch |err| switch (err) {
            error.OutOfMemory, error.CatalogRoutingSnapshotTimeout, error.Canceled, error.DeadlineExceeded, error.UnsupportedOperation => return err,
            error.Cancelled => return error.Canceled,
            else => return error.StorageReadTemporarilyUnavailable,
        };
    }

    /// Confirm the exact active drain round after sampling the data prefix.
    pub fn fetchStatementBarrier(self: *MetadataHttpClient, base_uri: []const u8, input: routes.StatementPreparationRequest, budget: RequestBudget) !routes.StatementBarrierGrant {
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        try input.validate();
        const round = input.barrier_round orelse return error.InvalidTableTransitionFence;
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var reply = try self.fetchCatalogReadAt(routes.StatementBarrierGrant, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        defer reply.deinit();
        const grant = reply.value;
        if (grant.receiver != input.split_receiver.? or !std.meta.eql(grant.round, round) or
            !std.meta.eql(grant.activation, input.digest)) return error.InvalidTableTransitionFence;
        try ensureRoutingBudget(budget);
        return grant;
    }

    pub fn fetchStatementSource(self: *MetadataHttpClient, base_uri: []const u8, input: routes.StatementPreparationRequest, budget: RequestBudget) !routes.StatementSourceGrant {
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        try input.validate();
        const step = input.source_step orelse return error.InvalidTableTransitionFence;
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var reply = try self.fetchCatalogReadAt(routes.StatementSourceGrant, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        defer reply.deinit();
        const grant = reply.value;
        if (grant.source != input.split_receiver.? or !std.meta.eql(grant.step, step) or
            !std.meta.eql(grant.activation, input.digest)) return error.InvalidTableTransitionFence;
        try ensureRoutingBudget(budget);
        return grant;
    }

    pub fn fetchStatementParent(self: *MetadataHttpClient, a: std.mem.Allocator, base_uri: []const u8, table: u64, name: []const u8, group: u64, digest: [32]u8, retire: bool, budget: RequestBudget) !@import("storage/statement_activation.zig").Split.ParentGrant {
        const Freeze = @import("storage/statement_activation.zig").Split.Freeze;
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        const input = routes.StatementPreparationRequest{ .table = table, .name = name, .digest = digest, .split_receiver = group, .parent = if (retire) .retire else .freeze };
        try input.validate();
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var reply = try self.fetchCatalogReadAt(routes.StatementParentReply, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        defer reply.deinit();
        const bytes = try reply.value.decode(a, group, retire);
        if (!std.meta.eql(Freeze.identity(bytes), digest)) return error.InvalidTableTransitionFence;
        const descriptor = try @import("storage/statement_activation.zig").Split.ParentDescriptor.read(a, bytes, retire);
        if (descriptor.cover().table != table) return error.InvalidTableTransitionFence;
        try ensureRoutingBudget(budget);
        const requires_donor = !retire and descriptor == .frozen and descriptor.frozen.split.kind == .merge and
            descriptor.frozen.split.destination.group == group;
        if (requires_donor != (reply.value.donor != null)) return error.InvalidTableTransitionFence;
        var donor = reply.value.donor;
        if (donor) |*source| source.uri = try a.dupe(u8, source.uri);
        return .{ .descriptor = descriptor, .retirement = reply.value.retirement, .donor = donor };
    }

    /// The delivery and its checked plan share the request arena.
    pub fn fetchStatementSplitDeliveryInArena(self: *MetadataHttpClient, a: std.mem.Allocator, base_uri: []const u8, table: u64, name: []const u8, group: u64, digest: [32]u8, budget: RequestBudget) !@import("storage/statement_activation.zig").Split.Delivery.Checked {
        const activation = @import("storage/statement_activation.zig");
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        const input = routes.StatementPreparationRequest{ .table = table, .name = name, .digest = digest, .split_receiver = group };
        try input.validate();
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var reply = try self.fetchCatalogReadAt(routes.StatementSplitReply, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        defer reply.deinit();
        const delivery = activation.Split.Delivery{
            .decision = try reply.value.decode(a, group),
            .parent_key = reply.value.parent_key,
            .other_parent_key = reply.value.other_parent_key,
        };
        const checked = try delivery.checkInArena(a, table, group, digest);
        try ensureRoutingBudget(budget);
        return checked;
    }

    pub fn confirmStatementPreparation(self: *MetadataHttpClient, base_uri: []const u8, input: routes.StatementPreparationRequest, budget: RequestBudget) !void {
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        try input.validate();
        const cached = input.confirm orelse return error.InvalidTableTransitionFence;
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var reply = try self.fetchCatalogReadAt(routes.StatementPreparationGrant, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        defer reply.deinit();
        const grant = reply.value;
        if (grant.metadata_group != cached.metadata_group or !std.meta.eql(grant.incarnation, cached.incarnation) or
            grant.table != input.table or !std.meta.eql(grant.prepared_digest, input.digest)) return error.InvalidTableTransitionFence;
        try ensureRoutingBudget(budget);
    }

    pub fn fetchStatementPreparation(self: *MetadataHttpClient, base_uri: []const u8, table: u64, name: []const u8, digest: [32]u8, budget: RequestBudget) !std.json.Parsed(@import("storage/statement_activation.zig").Intent) {
        const Intent = @import("storage/statement_activation.zig").Intent;
        if (self.internal_service == null) return error.Unauthorized;
        try ensureRoutingBudget(budget);
        const input = routes.StatementPreparationRequest{ .table = table, .name = name, .digest = digest };
        try input.validate();
        const body = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        var plan = try self.fetchCatalogReadAt(Intent, base_uri, .POST, routes.Routes.internal_statement_preparation, body, budget);
        errdefer plan.deinit();
        if (plan.value.table != table or !std.meta.eql(try plan.value.digest(self.alloc), digest)) return error.InvalidTableTransitionFence;
        try ensureRoutingBudget(budget);
        return plan;
    }

    pub fn fetchOwnerReadiness(self: *MetadataHttpClient, base_uri: []const u8, request: metadata_api.OwnerReadinessRequest, budget: ?RequestBudget) !std.json.Parsed(metadata_api.OwnerReadiness) {
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        return self.fetchCatalogReadAt(metadata_api.OwnerReadiness, base_uri, .POST, routes.Routes.internal_owner_readiness, body, budget) catch |err| switch (err) {
            error.OutOfMemory, error.CatalogRoutingSnapshotTimeout, error.Canceled, error.DeadlineExceeded, error.UnsupportedOperation => return err,
            error.Cancelled => return error.Canceled,
            // Legacy/malformed readiness replies are a peer capability or
            // availability failure, never an invalid public graph query.
            else => return error.StorageReadTemporarilyUnavailable,
        };
    }

    /// Construct only from a fresh authenticated capture, never from a caller's
    /// snapshot body. Physical destination ownership and legacy drainage remain
    /// independent native-owner checks before proposing this private command.
    pub fn authorizeSourceScopeIntent(self: *MetadataHttpClient, base_uri: []const u8, intent: @import("antfly_local_sources").storage_source_scope_control.Intent, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("antfly_local_sources").storage_source_scope_control.Command {
        try intent.validate();
        var snapshot = try self.captureSourceScope(base_uri, .{ .version = 1, .query = .{ .metadata_group_id = intent.owner.metadata_group_id, .metadata_incarnation = intent.owner.metadata_incarnation, .actor_table_id = intent.spec.actor_table_id, .source_id = intent.spec.source_id, .minimum_applied_index = intent.minimum_metadata_index } }, context);
        defer snapshot.deinit(self.alloc);
        try context.ensureActive();
        return snapshot.authorize(intent);
    }

    pub fn captureSourceScope(self: *MetadataHttpClient, base_uri: []const u8, input: @import("source_scope_wire.zig").Request, context: @import("antfly_local_sources").api_operation.RequestContext) !@import("source_scope_capture.zig").Snapshot {
        const scopes = @import("../api/source_scope_metadata.zig");
        try context.ensureActive();
        if (self.internal_service == null) return error.Unauthorized;
        const bytes = try scopes.wire.encodeRequest(self.alloc, input);
        defer self.alloc.free(bytes);
        const uri = try join(self.alloc, base_uri, scopes.path);
        defer self.alloc.free(uri);
        const timeout = @min(@as(u32, 5000), (try context.remainingTimeoutMs()) orelse 5000);
        var signal = http_common.RequestCancellation.fromToken(context.cancellation);
        const budget: RequestBudget = .{ .deadline_ns = platform_time.monotonicNs() +| @as(u64, timeout) * std.time.ns_per_ms, .cancellation = &signal };
        var response = self.executeWithRetryPolicy(.routing, .{ .method = .POST, .uri = uri, .body = bytes, .content_type = "application/json", .timeout_ms = timeout, .max_response_bytes = scopes.wire.max_reply_bytes, .cancellation = &signal }, budget, .replay_safe) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown, error.Timeout, error.ConnectionTimedOut, error.ConnectionRefused, error.ConnectionResetByPeer, error.BrokenPipe, error.EndOfStream, error.HttpConnectionClosing => return error.ReadUnavailable,
            else => return err,
        };
        defer response.deinit(self.alloc);
        try context.ensureActive();
        if (response.status != 200) return switch (response.status) {
            400 => error.InvalidSourceControl,
            401 => error.Unauthorized,
            403 => error.Forbidden,
            404, 405, 501 => error.ChangefeedCapabilityUnsupported,
            409 => error.SourceBindingConflict,
            else => error.StorageReadTemporarilyUnavailable,
        };
        if (response.body.len > scopes.wire.max_reply_bytes) return error.SourceControlCorrupt;
        var ack_count: usize = 0;
        for (response.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, scopes.ack_header)) {
            if (!std.mem.eql(u8, header.value, scopes.ack_value)) return error.SourceControlCorrupt;
            ack_count += 1;
        };
        const media_type = response.header("Content-Type") orelse response.content_type orelse return error.SourceControlCorrupt;
        if (ack_count != 1 or !std.ascii.eqlIgnoreCase(media_type, "application/json") or response.header(routes.Routes.raft_mutation_outcome_header) != null) return error.SourceControlCorrupt;
        var snapshot = try scopes.wire.decodeReply(self.alloc, input, response.body);
        errdefer snapshot.deinit(self.alloc);
        try context.ensureActive();
        return snapshot;
    }

    pub fn accessChangefeedState(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../api/changefeed_metadata.zig").Request, request: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("../api/changefeed_metadata.zig").Reply) {
        const feeds = @import("../api/changefeed_metadata.zig");
        try input.validate();
        const wire_limit: usize = if (input.action == .scan_maintenance) feeds.max_scan_wire_bytes else feeds.max_wire_bytes;
        const mutates = input.action == .mutate;
        var parsed = try self.accessFencedCatalog(feeds.Reply, base_uri, feeds.path, wire_limit, mutates, null, input, request);
        errdefer parsed.deinit();
        parsed.value.validate(self.alloc, input) catch |err| return if (mutates) error.MetadataMutationOutcomeUnknown else err;
        return parsed;
    }

    pub fn accessPgPublication(self: *MetadataHttpClient, base_uri: []const u8, input: @import("pg_publication.zig").Request, request: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(@import("pg_publication.zig").Reply) {
        const publication = @import("pg_publication.zig");
        try input.validate();
        const mutates = input.write != null;
        var parsed = try self.accessFencedCatalog(publication.Reply, base_uri, publication.path, publication.max_transport_bytes, mutates, error.PgPublicationConflict, input, request);
        errdefer parsed.deinit();
        parsed.value.validate(input) catch |err| return if (mutates) error.MetadataMutationOutcomeUnknown else err;
        return parsed;
    }

    fn accessFencedCatalog(self: *MetadataHttpClient, comptime Reply: type, base_uri: []const u8, path: []const u8, wire_limit: usize, mutates: bool, conflict: ?anyerror, input: anytype, request: @import("antfly_local_sources").api_operation.RequestContext) !std.json.Parsed(Reply) {
        try request.ensureActive();
        const bytes = try record_json.valueAlloc(self.alloc, input, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(bytes);
        if (bytes.len > wire_limit) return error.InvalidChangefeed;
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        const timeout = @min(@as(u32, 5000), (try request.remainingTimeoutMs()) orelse 5000);
        var signal = http_common.RequestCancellation.fromToken(request.cancellation);
        // Translate the remaining budget once into the executor's platform
        // clock. The request's absolute deadline may use a borrowed test clock.
        const transport_budget: RequestBudget = .{ .deadline_ns = platform_time.monotonicNs() +| @as(u64, timeout) * std.time.ns_per_ms, .cancellation = &signal };
        const policy: RetryPolicy = if (mutates) .at_most_once else .replay_safe;
        var response = self.executeWithRetryPolicy(.routing, .{ .method = .POST, .uri = uri, .body = bytes, .content_type = "application/json", .timeout_ms = timeout, .max_response_bytes = wire_limit, .cancellation = &signal }, transport_budget, policy) catch |err| {
            if (mutates) return err;
            return switch (err) {
                error.MetadataMutationOutcomeUnknown, error.Timeout, error.ConnectionTimedOut, error.ConnectionRefused, error.ConnectionResetByPeer, error.BrokenPipe, error.EndOfStream, error.HttpConnectionClosing => error.ReadUnavailable,
                else => err,
            };
        };
        defer response.deinit(self.alloc);
        if (mutates) {
            const outcome = (try uniqueMutationOutcome(response)) orelse return error.MetadataMutationOutcomeUnknown;
            if (std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed)) {
                if (response.status == 400) return error.InvalidChangefeed;
                if (response.status == 403) return error.Forbidden;
                if (response.status == 409 and conflict != null) return conflict.?;
            }
            if (response.status != 200 or !std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_committed)) return error.MetadataMutationOutcomeUnknown;
        }
        if (response.status != 200) return error.StorageReadTemporarilyUnavailable;
        var parsed = record_json.parseFromSlice(Reply, self.alloc, response.body, .{ .allocate = .alloc_always }) catch |err| return if (mutates) error.MetadataMutationOutcomeUnknown else err;
        errdefer parsed.deinit();
        request.ensureActive() catch |err| return if (mutates) error.MetadataMutationOutcomeUnknown else err;
        return parsed;
    }

    pub fn fetchDecisionAdmission(self: *MetadataHttpClient, base_uri: []const u8, request: metadata_api.DecisionAdmissionRequest, budget: ?RequestBudget) !std.json.Parsed(metadata_api.DecisionAdmission) {
        const body = try record_json.valueAlloc(self.alloc, request, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        const path = if (request.table_batch != null) routes.Routes.internal_transaction_admission else routes.Routes.internal_decision_admission;
        return self.fetchCatalogReadAt(metadata_api.DecisionAdmission, base_uri, .POST, path, body, budget) catch |err| switch (err) {
            error.OutOfMemory, error.CatalogRoutingSnapshotTimeout, error.Canceled, error.DeadlineExceeded, error.UnsupportedOperation => return err,
            error.Cancelled => return error.Canceled,
            // Older peers cannot certify transition stability.
            else => return error.StorageReadTemporarilyUnavailable,
        };
    }

    pub fn fetchRaftSnapshotPolicy(self: *MetadataHttpClient, base_uri: []const u8, group: u64, budget: ?RequestBudget) !std.json.Parsed(metadata_api.RaftSnapshotPolicy) {
        const body = try std.json.Stringify.valueAlloc(self.alloc, .{ .group_id = group }, .{});
        defer self.alloc.free(body);
        var parsed = try self.fetchCatalogReadAt(metadata_api.RaftSnapshotPolicy, base_uri, .POST, routes.Routes.internal_raft_snapshot_policy, body, budget);
        errdefer parsed.deinit();
        try parsed.value.validate(group);
        return parsed;
    }

    pub fn fetchPrivacyPolicyBinding(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, budget: ?RequestBudget) !std.json.Parsed(metadata_api.PrivacyPolicyBinding) {
        const body = try record_json.valueAlloc(self.alloc, metadata_api.CatalogTableRoutingSnapshotRequest{ .table_name = table_name }, .{});
        defer self.alloc.free(body);
        var parsed = try self.fetchCatalogReadAt(metadata_api.PrivacyPolicyBinding, base_uri, .POST, routes.Routes.internal_privacy_policy_binding, body, budget);
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }

    fn fetchRoutingSnapshotAt(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: ?[]const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingSnapshot) {
        return self.fetchCatalogReadAt(metadata_api.CatalogRoutingSnapshot, base_uri, method, path, body, budget);
    }

    // All replies from the private preparation endpoint carry authority.
    // Share the same maximum between the transport and the record decoder.
    fn statementReplyLimit(comptime Result: type) ?usize {
        if (Result == routes.StatementPreparationGrant) return routes.StatementPreparationGrant.wire_limit;
        if (Result == routes.StatementBarrierGrant or Result == routes.StatementSourceGrant) return 4096;
        if (Result == routes.StatementSplitReply or Result == routes.StatementParentReply) return routes.StatementSplitReply.wire_limit;
        if (Result == @import("storage/statement_activation.zig").Intent) return routes.StatementPreparationReply.plan_wire_limit;
        return null;
    }

    fn fetchCatalogReadAt(self: *MetadataHttpClient, comptime Result: type, base_uri: []const u8, method: http_common.Method, path: []const u8, body: ?[]const u8, budget: ?RequestBudget) !std.json.Parsed(Result) {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        const statement_limit = comptime statementReplyLimit(Result);
        var request: http_common.HttpRequest = .{
            .method = method,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
            .max_response_bytes = if (statement_limit) |limit| limit else if (Result == metadata_api.CatalogRoutingChangeToken or Result == metadata_api.RaftSnapshotPolicy or Result == metadata_api.PrivacyPolicyBinding or Result == metadata_api.OwnerReadiness or Result == metadata_api.DecisionAdmission) 4096 else null,
        };
        if (method == .POST) {
            request.body = body orelse "{}";
            request.content_type = "application/json";
        }
        var resp = self.executeWithRetryPolicy(.routing, request, budget, .replay_safe) catch |err| switch (err) {
            error.Timeout, error.DeadlineExceeded => return error.CatalogRoutingSnapshotTimeout,
            error.ResponseTooLarge => return if (statement_limit != null) error.InvalidTableTransitionFence else err,
            else => return err,
        };
        defer resp.deinit(self.alloc);
        if (statement_limit != null or Result == metadata_api.CatalogRoutingSnapshot or Result == metadata_api.RaftSnapshotPolicy)
            try requireSnapshotAccess(resp.status);
        // A leader rejected this exact prepared cut. Trying another peer
        // cannot make that obsolete installation request authoritative.
        if ((resp.status == 400 or resp.status == 409) and std.mem.eql(u8, path, routes.Routes.internal_statement_preparation))
            return error.InvalidTableTransitionFence;
        if (Result == routes.StatementSourceGrant and resp.status == 503 and
            std.mem.eql(u8, resp.body, @errorName(error.TransitionOperationBusy)))
            return error.TransitionOperationBusy;
        try requireCatalogReadStatus(resp);
        // Custom executors may ignore transport limits. A malformed or
        // oversized grant must not become a request to try another voter.
        var parsed = if (statement_limit) |limit| blk: {
            if (resp.status != 200 or resp.body.len > limit) return error.InvalidTableTransitionFence;
            break :blk record_json.parseFromSlice(Result, self.alloc, resp.body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidTableTransitionFence,
            };
        } else try parseJson(Result, self.alloc, resp.body);
        errdefer parsed.deinit();
        try ensureRoutingBudget(budget);
        return parsed;
    }

    pub fn waitForRoutingChange(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        observed_token: metadata_api.CatalogRoutingChangeToken,
        confirm_absence: bool,
        budget: RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRoutingChangeResult) {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_routing_authority);
        defer self.alloc.free(uri);

        const now_ns = budget.nowNs();
        if (now_ns >= budget.deadline_ns) return error.CatalogRoutingSnapshotTimeout;
        const body = try record_json.valueAlloc(self.alloc, metadata_api.CatalogRoutingChangeRequest{
            .observed_token = observed_token,
            .confirm_absence = confirm_absence,
        }, .{});
        defer self.alloc.free(body);
        var resp = self.executeWithRetryPolicy(.routing, .{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, budget, .replay_safe) catch |err| switch (err) {
            error.Timeout, error.DeadlineExceeded => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
        defer resp.deinit(self.alloc);
        try requireCatalogReadStatus(resp);
        var parsed = try parseJson(metadata_api.CatalogRoutingChangeResult, self.alloc, resp.body);
        errdefer parsed.deinit();
        try ensureRoutingBudget(budget);
        return parsed;
    }

    pub fn awaitCatalogRoute(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        request: metadata_api.CatalogRouteResolveRequest,
        budget: RequestBudget,
    ) !std.json.Parsed(metadata_api.CatalogRouteResolveResult) {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_await_route);
        defer self.alloc.free(uri);
        const now_ns = budget.nowNs();
        if (now_ns >= budget.deadline_ns) return error.CatalogRoutingSnapshotTimeout;
        const body = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(body);
        var resp = self.executeWithRetryPolicy(.routing, .{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, budget, .replay_safe) catch |err| switch (err) {
            error.Timeout, error.DeadlineExceeded => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
        defer resp.deinit(self.alloc);
        try requireCatalogReadStatus(resp);
        var parsed = try parseJson(metadata_api.CatalogRouteResolveResult, self.alloc, resp.body);
        errdefer parsed.deinit();
        try ensureRoutingBudget(budget);
        return parsed;
    }

    fn requireCatalogReadStatus(response: http_common.HttpResponse) !void {
        return switch (response.status) {
            200...299 => {},
            404, 405 => error.UnsupportedOperation,
            504 => error.CatalogRoutingSnapshotTimeout,
            503 => if (std.mem.eql(u8, response.body, "CatalogPublicationProofPending"))
                error.CatalogRoutingUnavailable
            else
                error.UnexpectedHttpStatus,
            else => error.UnexpectedHttpStatus,
        };
    }

    pub fn validateCatalogPublication(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        contract: metadata_api.CatalogPublicationContract,
    ) !bool {
        const body = try record_json.valueAlloc(self.alloc, contract, .{});
        defer self.alloc.free(body);
        self.requestWithBody(
            base_uri,
            .POST,
            routes.Routes.internal_catalog_publication_check,
            body,
            null,
            null,
            error.CatalogChanged,
        ) catch |err| switch (err) {
            error.CatalogChanged => return false,
            else => return err,
        };
        return true;
    }

    pub fn validateCatalogTablePublication(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        contract: metadata_api.CatalogTablePublicationContract,
    ) !bool {
        const body = try record_json.valueAlloc(self.alloc, contract, .{});
        defer self.alloc.free(body);
        self.requestWithBody(
            base_uri,
            .POST,
            routes.Routes.internal_catalog_table_publication_check,
            body,
            null,
            null,
            error.CatalogChanged,
        ) catch |err| switch (err) {
            error.CatalogChanged => return false,
            else => return err,
        };
        return true;
    }

    pub fn validateCatalogGroupRetirement(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        contract: metadata_api.CatalogGroupRetirementContract,
    ) !metadata_api.CatalogGroupRetirementValidation {
        const body = try record_json.valueAlloc(self.alloc, contract, .{});
        defer self.alloc.free(body);
        var parsed = try self.requestJsonWithBody(
            metadata_api.CatalogGroupRetirementValidation,
            base_uri,
            .POST,
            routes.Routes.internal_catalog_group_retirement_check,
            body,
            error.InvalidArgument,
            null,
            null,
        );
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn listTableRanges(self: *MetadataHttpClient, base_uri: []const u8, table_id: u64) !std.json.Parsed([]metadata_table_manager.RangeRecord) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{
            routes.Routes.table_ranges_prefix,
            table_id,
            routes.Routes.table_ranges_suffix,
        });
        defer self.alloc.free(path);
        return try self.getJson([]metadata_table_manager.RangeRecord, base_uri, path);
    }

    pub fn listGroupPlacement(self: *MetadataHttpClient, base_uri: []const u8, group_id: u64) !std.json.Parsed([]raft_reconciler.PlacementIntent) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{
            routes.Routes.group_placement_prefix,
            group_id,
            routes.Routes.group_placement_suffix,
        });
        defer self.alloc.free(path);
        return try self.getJson([]raft_reconciler.PlacementIntent, base_uri, path);
    }

    pub fn listActiveTransitions(self: *MetadataHttpClient, base_uri: []const u8) !std.json.Parsed(ActiveTransitionsResponse) {
        return try self.getJson(ActiveTransitionsResponse, base_uri, routes.Routes.active_transitions);
    }

    /// Returns `error.ReallocationOutcomeUnknown` when transport fails after
    /// admission may have occurred. Callers must observe metadata state before
    /// deciding whether to submit a new reallocation generation.
    pub fn triggerReallocate(self: *MetadataHttpClient, base_uri: []const u8) !void {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_reallocate);
        defer self.alloc.free(uri);

        var resp = self.executeWithRetryPolicy(.transport, .{
            .method = .POST,
            .uri = uri,
            .body = "",
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, null, .at_most_once) catch |err| switch (err) {
            error.MetadataMutationOutcomeUnknown => return error.ReallocationOutcomeUnknown,
            else => return err,
        };
        defer resp.deinit(self.alloc);
        const disposition = uniqueMutationOutcome(resp) catch return error.ReallocationOutcomeUnknown;
        if (resp.status == 503) {
            // Only the catalog's exact upgrade refusal carries that verdict.
            // A generic 503 can have come from a proxy after submission.
            if (!std.mem.eql(u8, resp.body, routes.Routes.reallocation_upgrade_required) or
                resp.header(http_common.metadata_not_leader_header) != null or
                resp.header(http_common.metadata_mutation_not_admitted_header) != null or
                (disposition != null and !std.mem.eql(u8, disposition.?, routes.Routes.raft_mutation_outcome_not_proposed)))
                return error.ReallocationOutcomeUnknown;
            return error.ReallocationProtocolUpgradeRequired;
        }
        if (resp.status == 408 or resp.status >= 500) return error.ReallocationOutcomeUnknown;
        if (disposition) |outcome| {
            const expected = if (resp.status >= 200 and resp.status < 300) routes.Routes.raft_mutation_outcome_committed else routes.Routes.raft_mutation_outcome_not_proposed;
            if (!std.mem.eql(u8, outcome, expected)) return error.ReallocationOutcomeUnknown;
        }
        try mapStatus(resp.status, null, null, null);
    }

    pub fn upsertNode(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_nodes);
        defer self.alloc.free(uri);
        var response = try self.executeWithRetryPolicy(.transport, .{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, null, .at_most_once);
        defer response.deinit(self.alloc);
        // The v17 decoder preflight rejects before proposing a UUID-bearing
        // store record. Keep this verdict distinct from an ambiguous transport
        // or mutation failure so only that response can use legacy fallback.
        const outcome = try uniqueMutationOutcome(response);
        if (response.status == 503 and std.mem.eql(u8, outcome orelse "", routes.Routes.raft_mutation_outcome_not_applied))
            return error.MetadataMutationNotApplied;
        // The discovery loop can try a different voter on ordinary HTTP
        // errors. A proxy timeout or a partial registration must go through
        // the linearizable visibility check before any new submission.
        if (response.status == 408 or response.status >= 500) return error.MetadataMutationOutcomeUnknown;
        if (outcome) |evidence| {
            const expected = if (response.status >= 200 and response.status < 300) routes.Routes.raft_mutation_outcome_committed else routes.Routes.raft_mutation_outcome_not_proposed;
            if (!std.mem.eql(u8, evidence, expected)) return error.MetadataMutationOutcomeUnknown;
        }
        if (response.status == 426) return error.TableTopologyProtocolUpgradeRequired;
        try mapResponseStatus(response, error.InvalidNodeRegistrationRequest, null, null);
    }

    /// Return the topology version activated across the metadata membership.
    /// Zero selects the baseline registration when the route is unavailable on
    /// a released peer. Transient failures and malformed replies remain errors.
    pub fn storeRootActivatedVersion(self: *MetadataHttpClient, base_uri: []const u8) !u16 {
        return self.storeRootActivatedVersionWithBudget(base_uri, null);
    }

    pub fn storeRootActivatedVersionWithBudget(self: *MetadataHttpClient, base_uri: []const u8, budget: ?RequestBudget) !u16 {
        const ready = (try self.decoderReadiness(metadata_api.StoreDecoderReadiness, base_uri, routes.Routes.internal_store_root_readiness, topology_protocol.store_root_uuid_decoder_version, budget)) orelse return 0;
        return ready.activated_version;
    }

    /// Separate authenticated v18 admission. Old leaders do not expose this
    /// route, so callers omit the public key rather than appending a command
    /// their followers cannot decode.
    pub fn storeRootSigningReadiness(self: *MetadataHttpClient, base_uri: []const u8) !bool {
        return (try self.storeDecoderReadiness(base_uri, routes.Routes.internal_store_root_signing_readiness, topology_protocol.store_root_signing_decoder_version)) != 0;
    }

    /// Absence is a safe rolling-upgrade verdict; transient/ambiguous failures
    /// are not permission to discard a capability already enrolled.
    pub fn schemaReaderReadiness(self: *MetadataHttpClient, base_uri: []const u8) !bool {
        const version = self.storeDecoderReadiness(base_uri, routes.Routes.internal_schema_reader_readiness, topology_protocol.schema_reader_admission_version) catch |err| return switch (err) {
            error.InvalidStoreRootReadinessResponse => error.InvalidSchemaReaderReadinessResponse,
            error.StoreRootReadinessUnavailable => error.SchemaReaderReadinessUnavailable,
            else => err,
        };
        return version != 0;
    }

    pub fn graphPublicationJournalReadiness(self: *MetadataHttpClient, base_uri: []const u8, budget: ?RequestBudget) !?metadata_api.GraphPublicationJournalReadiness {
        return self.decoderReadiness(metadata_api.GraphPublicationJournalReadiness, base_uri, routes.Routes.internal_graph_publication_journal_readiness, topology_protocol.graph_publication_journal_version, budget);
    }

    fn storeDecoderReadiness(self: *MetadataHttpClient, base_uri: []const u8, route: []const u8, required_version: u16) !u16 {
        const ready = (try self.decoderReadiness(metadata_api.StoreDecoderReadiness, base_uri, route, required_version, null)) orelse return 0;
        return ready.activated_version;
    }

    fn decoderReadiness(self: *MetadataHttpClient, comptime Result: type, base_uri: []const u8, route: []const u8, required_version: u16, budget: ?RequestBudget) !?Result {
        const max_response_bytes = 1024;
        const uri = try join(self.alloc, base_uri, route);
        defer self.alloc.free(uri);
        var response = self.executeWithRetryBudget(.{
            .method = .POST,
            .uri = uri,
            .body = "",
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
            .max_response_bytes = max_response_bytes,
        }, budget) catch |err| switch (err) {
            error.ResponseTooLarge => return error.InvalidStoreRootReadinessResponse,
            else => return err,
        };
        defer response.deinit(self.alloc);
        if (response.status == 404 or response.status == 405 or response.status == 426) return null;
        if (response.status != 200) return error.StoreRootReadinessUnavailable;
        if (response.body.len > max_response_bytes) return error.InvalidStoreRootReadinessResponse;
        var parsed = parseJson(Result, self.alloc, response.body) catch
            return error.InvalidStoreRootReadinessResponse;
        defer parsed.deinit();
        if (parsed.value.activated_version < required_version)
            return error.InvalidStoreRootReadinessResponse;
        return parsed.value;
    }

    pub fn requestNodeShutdown(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        node_id: u64,
        body: []const u8,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{
            routes.Routes.internal_nodes_prefix,
            node_id,
            routes.Routes.internal_node_shutdown_suffix,
        });
        defer self.alloc.free(path);
        try self.requestWithBody(base_uri, .PUT, path, body, error.InvalidNodeShutdownRequest, error.NodeNotFound, null);
    }

    pub fn cancelNodeShutdown(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        node_id: u64,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}{s}", .{
            routes.Routes.internal_nodes_prefix,
            node_id,
            routes.Routes.internal_node_shutdown_suffix,
        });
        defer self.alloc.free(path);
        try self.requestNoBody(base_uri, .DELETE, path, null, null, null);
    }

    pub fn finalizeNodeShutdown(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        node_id: u64,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{d}", .{
            routes.Routes.internal_nodes_prefix,
            node_id,
        });
        defer self.alloc.free(path);
        try self.requestNoBody(base_uri, .DELETE, path, null, null, null);
    }

    pub fn reportNodeStatus(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8) !void {
        _ = try self.reportNodeStatusWithReferenceSupport(base_uri, body);
    }

    pub fn reportNodeStatusWithReferenceSupport(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8) !bool {
        return self.reportNodeStatusWithReferenceSupportAndBudget(base_uri, body, null);
    }

    pub fn reportNodeStatusWithReferenceSupportAndBudget(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8, budget: ?RequestBudget) !bool {
        const route = try nodeStatusRouteForBody(self.alloc, body);
        defer self.alloc.free(route);
        const uri = try join(self.alloc, base_uri, route);
        defer self.alloc.free(uri);
        var resp = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .timeout_ms = default_request_timeout_ms }, budget);
        defer resp.deinit(self.alloc);
        try mapResponseStatus(resp, error.InvalidStoreStatusRequest, error.UnknownStore, null);
        return responseHasHeaderValueAnyStatus(resp, metadata_table_manager.store_runtime_reference_header, "1");
    }

    pub fn reportNodeBaseline(self: *MetadataHttpClient, base_uri: []const u8, store_id: u64, body: []const u8) !@import("store_report_baseline.zig").Progress {
        return self.reportNodeBaselineWithBudget(base_uri, store_id, body, null);
    }

    pub fn reportNodeBaselineWithBudget(self: *MetadataHttpClient, base_uri: []const u8, store_id: u64, body: []const u8, budget: ?RequestBudget) !@import("store_report_baseline.zig").Progress {
        const path = try std.fmt.allocPrint(self.alloc, "/internal/v1/nodes/{d}/status/baseline", .{store_id});
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        var resp = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .timeout_ms = default_request_timeout_ms }, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 405) return error.UnsupportedOperation;
        try mapResponseStatus(resp, error.InvalidStoreStatusRequest, error.UnsupportedOperation, error.StoreReportBaseMismatch);
        var parsed = try record_json.parseFromSlice(@import("store_report_baseline.zig").Progress, self.alloc, resp.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }
    pub fn reportNodeUpdate(self: *MetadataHttpClient, base_uri: []const u8, store_id: u64, body: []const u8) !store_report_update.Cursor {
        return self.reportNodeUpdateWithBudget(base_uri, store_id, body, null);
    }

    pub fn reportNodeUpdateWithBudget(self: *MetadataHttpClient, base_uri: []const u8, store_id: u64, body: []const u8, budget: ?RequestBudget) !store_report_update.Cursor {
        const path = try std.fmt.allocPrint(self.alloc, "/internal/v1/nodes/{d}/status/update", .{store_id});
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        var resp = try self.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = body, .content_type = "application/json", .timeout_ms = default_request_timeout_ms }, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 405) return error.UnsupportedOperation;
        try mapResponseStatus(resp, error.InvalidStoreStatusRequest, error.UnsupportedOperation, error.StoreReportBaseMismatch);
        var parsed = try record_json.parseFromSlice(store_report_update.Cursor, self.alloc, resp.body, .{});
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn reportNodeHeartbeat(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8) !void {
        return self.reportNodeHeartbeatWithBudget(base_uri, body, null);
    }

    pub fn reportNodeHeartbeatWithBudget(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8, budget: ?RequestBudget) !void {
        const route = try nodeStatusRouteForBody(self.alloc, body);
        defer self.alloc.free(route);
        const path = try std.fmt.allocPrint(self.alloc, "{s}/heartbeat", .{route});
        defer self.alloc.free(path);
        try self.requestWithBodyBudget(base_uri, .POST, path, body, error.InvalidStoreStatusRequest, error.UnsupportedOperation, error.StoreReportBaseMismatch, budget);
    }

    pub fn upsertSchemaProgressBatch(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8, budget: ?RequestBudget) !void {
        try self.requestWithBodyBudget(base_uri, .POST, routes.Routes.internal_schema_progress_batch, body, error.InvalidSchemaProgressRequest, error.UnsupportedOperation, null, budget);
    }

    pub fn upsertSchemaProgress(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        try self.requestWithBody(base_uri, .POST, routes.Routes.internal_schema_progress, body, error.InvalidSchemaProgressRequest, null, null);
    }

    pub fn upsertSchemaProgressWithBudget(self: *MetadataHttpClient, base_uri: []const u8, body: []const u8, budget: ?RequestBudget) !void {
        try self.requestWithBodyBudget(base_uri, .POST, routes.Routes.internal_schema_progress, body, error.InvalidSchemaProgressRequest, null, null, budget);
    }

    pub fn upsertRestoreProgress(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        try self.requestWithBody(base_uri, .POST, routes.Routes.internal_restore_progress, body, error.InvalidRestoreProgressRequest, null, null);
    }

    pub fn removeRestoreProgress(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        try self.requestWithBody(base_uri, .POST, routes.Routes.internal_restore_progress_remove, body, error.InvalidRestoreProgressRequest, null, null);
    }

    pub fn syncRestoreProgress(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        if (body.len > metadata_table_manager.max_restore_progress_sync_body_bytes)
            return error.RestoreProgressSyncRequestTooLarge;
        try self.requestWithBody(base_uri, .POST, routes.Routes.internal_restore_progress_sync, body, error.InvalidRestoreProgressRequest, null, null);
    }

    pub fn restoreExtensions(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        body: []const u8,
    ) !void {
        try self.requestLifecycleMutation(void, base_uri, .POST, routes.Routes.internal_extension_restore, body, error.InvalidExtensionRestoreRequest, null, null);
    }

    pub fn installExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
        body: []const u8,
    ) !std.json.Parsed(extension_domain.InstalledExtension) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ routes.Routes.internal_extensions_prefix, name });
        defer self.alloc.free(path);
        return try self.requestLifecycleMutation(extension_domain.InstalledExtension, base_uri, .POST, path, body, error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn updateExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
        body: []const u8,
    ) !std.json.Parsed(extension_domain.InstalledExtension) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{ routes.Routes.internal_extensions_prefix, name, routes.Routes.internal_extension_update_suffix });
        defer self.alloc.free(path);
        return try self.requestLifecycleMutation(extension_domain.InstalledExtension, base_uri, .POST, path, body, error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn dropExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
        body: []const u8,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{ routes.Routes.internal_extensions_prefix, name, routes.Routes.internal_extension_drop_suffix });
        defer self.alloc.free(path);
        try self.requestLifecycleMutation(void, base_uri, .POST, path, body, error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn enableExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
    ) !std.json.Parsed(extension_domain.InstalledExtension) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{ routes.Routes.internal_extensions_prefix, name, routes.Routes.internal_extension_enable_suffix });
        defer self.alloc.free(path);
        return try self.requestLifecycleMutation(extension_domain.InstalledExtension, base_uri, .POST, path, "{}", error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn disableExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
    ) !std.json.Parsed(extension_domain.InstalledExtension) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{ routes.Routes.internal_extensions_prefix, name, routes.Routes.internal_extension_disable_suffix });
        defer self.alloc.free(path);
        return try self.requestLifecycleMutation(extension_domain.InstalledExtension, base_uri, .POST, path, "{}", error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn configureExtension(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        name: []const u8,
        body: []const u8,
    ) !std.json.Parsed(extension_domain.InstalledExtension) {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{ routes.Routes.internal_extensions_prefix, name, routes.Routes.internal_extension_config_suffix });
        defer self.alloc.free(path);
        return try self.requestLifecycleMutation(extension_domain.InstalledExtension, base_uri, .PUT, path, body, error.InvalidExtensionLifecycleRequest, error.ExtensionNotInstalled, error.ExtensionAlreadyInstalled);
    }

    pub fn createTable(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
        });
        defer self.alloc.free(path);
        try self.requestLifecycleMutation(void, base_uri, .POST, path, body, error.InvalidCreateTableRequest, null, null);
    }

    pub fn dropTable(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
        });
        defer self.alloc.free(path);
        // This direct route has only the physical name. A lost reply may
        // leave that name free for a different table before the next call.
        try self.requestLifecycleMutation(void, base_uri, .DELETE, path, null, null, error.TableNotFound, error.TableTransitionActive);
    }

    pub fn dropTableExact(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !topology_protocol.DropResult {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
        });
        defer self.alloc.free(path);
        const WireResult = struct {
            table_id: u64,
            expected_transition_generation: u64,
        };
        var parsed = try self.requestLifecycleMutation(WireResult, base_uri, .DELETE, path, null, null, error.TableNotFound, error.TableTransitionActive);
        defer parsed.deinit();
        if (parsed.value.table_id == 0) return error.MetadataMutationOutcomeUnknown;
        return .{
            .table_id = parsed.value.table_id,
            .expected_transition_generation = parsed.value.expected_transition_generation,
            .group_ids = try self.alloc.alloc(u64, 0),
        };
    }

    /// Forwards a public create to the current metadata leader's internal
    /// table route with at-most-once semantics. `error.NotLeader` proves the
    /// receiving node rejected the mutation before admission, while
    /// `error.RaftMutationRequestNotSent` proves the request never crossed the
    /// transport boundary. Ambiguous outcomes must not be replayed without an
    /// exact state probe.
    pub fn createTableForwarded(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        definition_json: []const u8,
    ) !void {
        return self.forwardTableMutation(
            base_uri,
            .create_table,
            table_name,
            definition_json,
            .{ .remaining_ms = 5_000, .forwards_remaining = 2, .campaign_allowed = true },
        );
    }

    pub fn dropTableForwarded(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
    ) !void {
        return self.forwardTableMutation(
            base_uri,
            .drop_table,
            table_name,
            null,
            .{ .remaining_ms = 5_000, .forwards_remaining = 2, .campaign_allowed = true },
        );
    }

    pub const sql_snapshot_header = "x-antfly-catalog-sql-snapshots";
    pub const sql_scope_supersession_header = "x-antfly-sql-scope-supersession";
    pub const sql_sequence_decoder_header = "x-antfly-sql-sequence-decoder";

    pub const CatalogRead = struct {
        sql_snapshot_version: u8 = 0,
        sql_scope_supersession_ready: bool = false,
        sql_sequence_decoder_ready: bool = false,
        body: []u8,
        metadata_group_id: u64,
        metadata_incarnation: metadata_api.MetadataClusterIncarnation,

        pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
            alloc.free(self.body);
        }
    };

    pub fn retirementPage(self: *MetadataHttpClient, base_uri: []const u8, request: @import("fk_initial_retirement_wire.zig").SignedPageRequest, remaining_ms: u32) !CatalogRead {
        try request.verify();
        return self.readSystemCatalog(base_uri, .{ .fk_initial_retirement_signed_page = request }, remaining_ms, null);
    }

    pub fn retirementAck(self: *MetadataHttpClient, base_uri: []const u8, request: @import("fk_initial_retirement_wire.zig").AckRequest, remaining_ms: u32) !@import("fk_initial_retirement_wire.zig").AckResponse {
        const bytes = try self.forwardSystemCatalog(base_uri, .{ .fk_initial_retirement_ack = request }, .{ .remaining_ms = remaining_ms, .forwards_remaining = 2, .campaign_allowed = true }, false);
        defer self.alloc.free(bytes);
        var parsed = try record_json.parseFromSlice(@import("fk_initial_retirement_wire.zig").AckResponse, self.alloc, bytes, .{});
        defer parsed.deinit();
        try parsed.value.validate(request);
        return parsed.value;
    }

    pub fn relationalIndexOwnerAck(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/publication.zig").Ack, remaining_ms: u32) !@import("relational_index/publication.zig").AckStatus {
        const publication = @import("relational_index/publication.zig");
        if (remaining_ms == 0) return error.Timeout;
        try request.validate();
        const bytes = try self.forwardSystemCatalog(base_uri, .{ .relational_index_owner_ack = request }, .{ .remaining_ms = remaining_ms, .forwards_remaining = 2, .campaign_allowed = true }, false);
        defer self.alloc.free(bytes);
        if (bytes.len == 0 or bytes.len > publication.max_ack_status_bytes) return error.MetadataMutationOutcomeUnknown;
        var parsed = record_json.parseFromSlice(publication.AckStatus, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        if (!(parsed.value.isAcknowledged(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
        return parsed.value;
    }

    pub fn acceptRelationalIndexSource(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/delivery_journal.zig").Request, remaining_ms: u32) !@import("relational_index/delivery_journal.zig").Status {
        return self.acceptRelationalIndexSourceControlled(base_uri, request, remaining_ms, null);
    }
    pub fn acceptRelationalIndexSourceControlled(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/delivery_journal.zig").Request, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/delivery_journal.zig").Status {
        const journal = @import("relational_index/delivery_journal.zig");
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        if (remaining_ms == 0) return error.Timeout;
        try request.signed.verify();
        const bytes = try self.forwardSystemCatalogControlled(base_uri, .{ .relational_index_source_accept = request }, .{ .remaining_ms = remaining_ms, .forwards_remaining = 2, .campaign_allowed = true }, false, cancellation);
        defer self.alloc.free(bytes);
        if (bytes.len == 0 or bytes.len > 16 * 1024) return error.MetadataMutationOutcomeUnknown;
        var parsed = record_json.parseFromSlice(journal.Status, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        if (!(parsed.value.isAccepted(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
        return parsed.value;
    }
    pub fn relationalIndexSourceAcceptanceStatus(self: *MetadataHttpClient, base_uri: []const u8, query: @import("relational_index/delivery_journal.zig").Query, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/delivery_journal.zig").Status {
        const journal = @import("relational_index/delivery_journal.zig");
        if (remaining_ms == 0) return error.Timeout;
        try query.validate();
        const observed = try self.readSystemCatalog(base_uri, .{ .relational_index_source_accept_status = query }, remaining_ms, cancellation);
        defer observed.deinit(self.alloc);
        if (observed.body.len == 0 or observed.body.len > 16 * 1024) return error.MetadataMutationOutcomeUnknown;
        var parsed = try record_json.parseFromSlice(journal.Status, self.alloc, observed.body, .{});
        defer parsed.deinit();
        if (!std.meta.eql(parsed.value.query, query)) return error.InvalidGenerationPublication;
        if (parsed.value.head) |head| {
            if (!std.mem.eql(u8, &head.metadata_incarnation, &observed.metadata_incarnation)) return error.MetadataIncarnationMismatch;
            _ = try head.encode();
        }
        return parsed.value;
    }
    pub fn completeRelationalIndexSourceControlled(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/delivery_journal.zig").CompletionRequest, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/delivery_journal.zig").Status {
        const journal = @import("relational_index/delivery_journal.zig");
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        if (remaining_ms == 0) return error.Timeout;
        try request.validate();
        const bytes = try self.forwardSystemCatalogControlled(base_uri, .{ .relational_index_source_complete = request }, .{ .remaining_ms = remaining_ms, .forwards_remaining = 2, .campaign_allowed = true }, false, cancellation);
        defer self.alloc.free(bytes);
        if (bytes.len == 0 or bytes.len > journal.max_completion_bytes) return error.MetadataMutationOutcomeUnknown;
        var parsed = record_json.parseFromSlice(journal.Status, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        if (!(parsed.value.isCompleted(request) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
        return parsed.value;
    }

    pub fn relationalIndexStatus(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/publication.zig").StatusRequest, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/publication.zig").AdmissionStatus {
        const publication = @import("relational_index/publication.zig");
        try request.validate();
        const observed = try self.readSystemCatalog(base_uri, .{ .relational_index_status = request }, remaining_ms, cancellation);
        defer observed.deinit(self.alloc);
        if (!std.mem.eql(u8, &observed.metadata_incarnation, &request.admission.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        if (observed.body.len == 0 or observed.body.len > publication.AdmissionStatus.max_wire_bytes) return error.InvalidCatalogRecord;
        var parsed = try record_json.parseFromSlice(publication.AdmissionStatus, self.alloc, observed.body, .{});
        defer parsed.deinit();
        _ = try parsed.value.isAdmitted(request.admission);
        return parsed.value;
    }

    pub fn relationalIndexAdmissionStatus(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/publication.zig").AdmissionRequest, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/publication.zig").AdmissionStatus {
        const publication = @import("relational_index/publication.zig");
        try request.validate();
        const observed = try self.readSystemCatalog(base_uri, .{ .relational_index_admission_status = request }, remaining_ms, cancellation);
        defer observed.deinit(self.alloc);
        if (!std.mem.eql(u8, &observed.metadata_incarnation, &request.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        if (observed.body.len == 0 or observed.body.len > publication.AdmissionStatus.max_wire_bytes) return error.InvalidCatalogRecord;
        var parsed = try record_json.parseFromSlice(publication.AdmissionStatus, self.alloc, observed.body, .{});
        defer parsed.deinit();
        _ = try parsed.value.isAdmitted(request);
        return parsed.value;
    }

    pub fn relationalIndexOwnerAckStatus(self: *MetadataHttpClient, base_uri: []const u8, request: @import("relational_index/publication.zig").Ack, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !@import("relational_index/publication.zig").AckStatus {
        const publication = @import("relational_index/publication.zig");
        try request.validate();
        const observed = try self.readSystemCatalog(base_uri, .{ .relational_index_owner_ack_status = request }, remaining_ms, cancellation);
        defer observed.deinit(self.alloc);
        if (!std.mem.eql(u8, &observed.metadata_incarnation, &request.signed.proof.identity.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        if (observed.body.len == 0 or observed.body.len > publication.max_ack_status_bytes) return error.InvalidCatalogRecord;
        var parsed = try record_json.parseFromSlice(publication.AckStatus, self.alloc, observed.body, .{});
        defer parsed.deinit();
        _ = try parsed.value.isAcknowledged(request);
        return parsed.value;
    }

    /// Read-only retries are safe. The response proves the metadata identity;
    /// callers need no preceding status/discovery round trip on the happy path.
    pub fn readSystemCatalog(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !CatalogRead {
        return self.readSystemCatalogObserved(base_uri, input, remaining_ms, cancellation, null);
    }

    const CatalogTiming = @import("antfly_local_sources").api_operation.CatalogTiming;

    pub fn readSystemCatalogObserved(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation, observation: ?*CatalogTiming) !CatalogRead {
        const timing = if (input == .resolve_many) observation else null;
        if (timing) |profile| profile.attempts +|= 1;
        const span = CatalogTiming.begin(timing, "rpc_ns");
        defer span.stop();
        switch (input.wire()) {
            .schema_validation, .table_retirement => return error.InvalidGenerationPublication,
            .store_bound => return error.InitialFkRetirementNotActivated,
            else => {},
        }
        if (input.isMutation()) return error.InvalidCatalogMutation;
        if (input == .schema_validation_owner_read) try input.schema_validation_owner_read.validate();
        if (input == .schema_validation_discover) try input.schema_validation_discover.validate();
        if (input == .schema_validation_work) try input.schema_validation_work.validate();
        if (input == .schema_validation_prepare) try input.schema_validation_prepare.validate();
        if (input == .schema_validation_status) try input.schema_validation_status.validate();
        if (input == .schema_validation_receipt_read) try input.schema_validation_receipt_read.validate();
        const budget_ms = @min(remaining_ms, raft_mutation_forwarding.max_remaining_ms);
        if (budget_ms == 0) return error.Timeout;
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        // A read may cross many elections or saturated peers inside one
        // request arena. Release each exchange independently, preserving
        // the caller's budget. Only the successful body escapes below.
        const scratch = @import("antfly_local_sources").sql_memory_budget.reclaimingAllocator(self.alloc);
        const body = try record_json.valueAlloc(scratch, input, .{
            .emit_null_optional_fields = input != .managed_checkpoint_authority,
        });
        defer scratch.free(body);
        if (body.len > system_catalog.max_command_bytes) return error.CatalogCommandTooLarge;
        const uri = try join(scratch, base_uri, "/internal/v1/system-catalog");
        defer scratch.free(uri);
        var remaining_buf: [10]u8 = undefined;
        const authority = @import("../system_catalog/setting_authority.zig");
        // Publication status is a principal-independent stamp. The internal
        // service credential authenticates this read; it must not require the
        // separate setting administrator/read grant used for policy contents.
        const grant = if (input.requiresAdministrativeGrant() or input.requiresSettingAuthorityReadGrant()) try authority.sign(scratch, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, if (input.requiresAdministrativeGrant()) .admin else .read, body, self.settingGrantSeconds()) else null;
        defer if (grant) |value| scratch.free(value);
        const headers = [_]http_common.RequestHeader{
            .{ .name = routes.Routes.raft_mutation_remaining_ms_header, .value = try std.fmt.bufPrint(&remaining_buf, "{d}", .{budget_ms}) },
            .{ .name = routes.Routes.raft_mutation_forwards_remaining_header, .value = "0" },
            .{ .name = routes.Routes.raft_mutation_campaign_allowed_header, .value = "false" },
            .{ .name = authority.header_name, .value = grant orelse "" },
            .{ .name = CatalogTiming.header, .value = "1" },
        };
        var response = try internal_service_auth.executeRequest(scratch, self.executor, .{ .method = .POST, .uri = uri, .headers = if (timing == null) headers[0 .. headers.len - 1] else &headers, .body = body, .content_type = "application/json", .timeout_ms = @min(default_request_timeout_ms, budget_ms), .cancellation = cancellation, .max_response_bytes = catalogResponseLimit(input) }, self.internal_service);
        defer response.deinit(scratch);
        if (input.isSchemaValidationCall()) {
            if (response.status != 200) {
                if (input == .scope_retirement_prepare or input == .scope_retirement_work or input == .scope_retirement_manifest or input == .scope_retirement_observation) {
                    if (@import("retirement/scope/wire.zig").definiteHttpFailure(response.status, response.body)) |err| return err;
                }
                return @import("schema_validation/read.zig").ownerReadHttpFailure(response.status, response.body) orelse error.RemoteUnavailable;
            }
            const media = responseHeader(response, "content-type") orelse return error.InvalidGenerationPublication;
            const token = std.mem.trim(u8, media[0 .. std.mem.indexOfScalar(u8, media, ';') orelse media.len], " \t");
            if (!std.ascii.eqlIgnoreCase(token, input.responseContentType())) return error.InvalidGenerationPublication;
        }
        if (input == .query_population_job and response.status != 200) {
            if (@import("query_population_job.zig").definiteHttpFailure(response.status, response.body)) |err| return err;
        }
        if (input == .sql_catalog_prepare and input.sql_catalog_prepare.security_label != null and response.status != 200) {
            inline for (.{ error.SqlInvalidParameterValue, error.SqlWrongObjectType, error.SqlAmbiguousFunction, error.SqlUndefinedProcedure, error.CatalogSourceUntracked }) |err| {
                if (response.status == system_catalog.httpStatus(err) and std.mem.eql(u8, response.body, @errorName(err))) return err;
            }
        }
        if (input == .fk_initial_create_prepare and response.status == system_catalog.httpStatus(error.UnsupportedSqlShape) and
            std.mem.eql(u8, response.body, @errorName(error.UnsupportedSqlShape))) return error.UnsupportedSqlShape;
        if ((input == .sql_catalog_prepare or input == .table_retirement_prepare or input == .fk_initial_create_prepare or input == .query_population_prepare or input == .constraint_name_prepare or input == .constraint_name_check) and response.status != 200) {
            if (system_catalog.definiteNamingError(response.status, response.body)) |err| return err;
            if (response.status == 405 and std.mem.eql(u8, response.body, "ExtensionOwnedObject")) return error.ExtensionOwnedObject;
        }
        if (input.isRelationalIndexOwnerCall()) if (@import("relational_index/publication.zig").ownerAckHttpFailure(response.status, response.body)) |err| return err;
        // v0.3.9 understands report updates but predates the canonical
        // basis lookup used after a conflict. Keep the original conflict so
        // the publisher discards its cursor and collects a fresh full report.
        // Never infer a committed cursor or acknowledge the disputed write.
        if (input == .store_report_basis and response.status == 400 and std.mem.eql(u8, response.body, "invalid catalog request"))
            return error.StoreReportBaseMismatch;
        if (input == .quepaxa_successor_plan and input.quepaxa_successor_plan.check_native_return_decoder) {
            if (response.status == 400 and std.mem.eql(u8, response.body, "invalid catalog request")) return error.TableTopologyProtocolUpgradeRequired;
            if (response.status == 409 and std.mem.eql(u8, response.body, "ConflictingSuccessorPlan")) return error.ConflictingSuccessorPlan;
            if (response.status == 409 and std.mem.eql(u8, response.body, "SuccessorPlanNotApplied")) return error.SuccessorPlanNotApplied;
        }
        if (response.status != 200) return switch (response.status) {
            // Older peers reject an unknown private Call tag before dispatch.
            // Only this exact response permits the authoritative legacy read;
            // permission, identity and ordinary validation failures stay errors.
            400 => if ((input == .lake_source_owner_read or input == .policy_definition_read or input == .managed_checkpoint_authority or input == .native_primary_point_route or input == .native_primary_backup_route or input == .native_primary_backup_plan or input == .native_primary_drop_target or input == .native_primary_retirement_route or input == .native_primary_canceled_restore_range or input == .native_primary_canceled_restore_mount or input == .native_primary_writer_resume_cut or input == .native_primary_canceled_restore_reclaim_cut or input == .native_primary_drain_scope or input == .native_primary_reclaim_cut or input == .verify_native_primary_retirement_support or input == .published_table_listing or (input == .sql_lock_read and input.sql_lock_read.retired_connection != null) or (input == .resolve_many and input.resolve_many.include_source_epoch)) and std.mem.eql(u8, response.body, "invalid catalog request"))
                error.UnsupportedOperation
            else if ((input == .fk_generation_publication_status or input == .fk_generation_publication_decision or
                input == .relational_index_owner_decision or
                input == .fk_generation_publication_source_decision or input == .fk_initial_create_status or
                input == .fk_initial_child_decision or input == .fk_initial_parent_decision) and
                std.mem.eql(u8, response.body, "InvalidGenerationPublication"))
                error.InvalidGenerationPublication
            else
                error.InvalidCatalogName,
            404 => error.CatalogNotFound,
            403 => error.Forbidden,
            409 => if ((input == .native_primary_preparation_cut or input == .native_primary_writer_cut or input == .native_primary_writer_resume_cut or input == .native_primary_canceled_restore_mount or input == .native_primary_backup_route or input == .native_primary_backup_plan or input == .observe_native_restore_publication) and std.mem.eql(u8, response.body, "NativePrimaryRetired"))
                error.NativePrimaryRetired
            else if (input == .observe_native_restore_publication and std.mem.eql(u8, response.body, "CatalogAlreadyExists"))
                error.CatalogAlreadyExists
            else if ((input == .native_primary_restore_route or input == .native_primary_preparation_cut or input == .native_primary_writer_cut or input == .native_primary_writer_resume_cut) and std.mem.eql(u8, response.body, "RestoreJobFenced"))
                error.RestoreJobFenced
            else if ((input == .native_primary_drain_scope or input == .native_primary_reclaim_cut or input == .native_primary_canceled_restore_reclaim_cut or input == .store_root_enrollment_status or input == .store_root_pq_pins or input == .sql_publication_capture_work or input == .managed_checkpoint_authority or input == .fk_initial_retirement_signed_page or input == .managed_file_work_page or input == .managed_file_provision_ticket or input == .managed_raft_bootstrap_ticket or input == .managed_cohort_attestation_scope or input == .managed_file_offer_assignment) and std.mem.eql(u8, response.body, "StoreRootEnrollmentChanged"))
                error.StoreRootEnrollmentChanged
            else if (input == .managed_checkpoint_authority and std.mem.eql(u8, response.body, "CheckpointActivationChanged"))
                error.CheckpointActivationChanged
            else if (input == .policy_publication_status and std.mem.eql(u8, response.body, "RowPolicyCatalogChanged"))
                error.RowPolicyCatalogChanged
            else if ((input == .fk_generation_publication_status or input == .fk_generation_publication_decision or
                input == .relational_index_owner_decision or
                input == .fk_generation_publication_source_decision or input == .fk_initial_create_status or
                input == .fk_initial_child_decision or input == .fk_initial_parent_decision) and
                std.mem.eql(u8, response.body, "GenerationPublicationNotFound"))
                error.GenerationPublicationNotFound
            else if ((input == .fk_generation_publication_status or input == .fk_generation_publication_decision or
                input == .relational_index_owner_decision or
                input == .fk_generation_publication_source_decision or input == .fk_initial_create_status or
                input == .fk_initial_child_decision or input == .fk_initial_parent_decision) and
                std.mem.eql(u8, response.body, "GenerationPublicationChanged"))
                error.GenerationPublicationChanged
            else
                error.CatalogGenerationChanged,
            413 => error.CatalogCommandTooLarge,
            426 => error.TableTopologyProtocolUpgradeRequired,
            503 => if (input.policy().consistency == .linearizable_receipt and std.mem.eql(u8, response.body, @errorName(error.MetadataMutationOutcomeUnknown)))
                error.MetadataMutationOutcomeUnknown
            else if ((input == .native_primary_drain_scope or input == .native_primary_backup_route or input == .native_primary_backup_plan or input == .native_primary_restore_route) and std.mem.eql(u8, response.body, "StorageOwnerAdmissionPending"))
                error.StorageOwnerAdmissionPending
            else if (std.mem.eql(u8, response.body, "CatalogPublicationProofPending"))
                error.CatalogPublicationProofPending
            else if (std.mem.eql(u8, response.body, @errorName(error.UnsupportedOperation)))
                error.UnsupportedOperation
            else
                error.NotLeader,
            else => error.RemoteUnavailable,
        };
        const group = responseHeader(response, "x-antfly-catalog-metadata-group") orelse return error.MetadataIncarnationUnavailable;
        const raw_incarnation = responseHeader(response, "x-antfly-catalog-metadata-incarnation") orelse return error.MetadataIncarnationUnavailable;
        if (raw_incarnation.len != 32) return error.InvalidMetadataIncarnation;
        const incarnation: metadata_api.MetadataClusterIncarnation = raw_incarnation[0..32].*;
        if (!@import("antfly_local_sources").metadata_incarnation.isValid(incarnation)) return error.InvalidMetadataIncarnation;
        const group_id = std.fmt.parseInt(u64, group, 10) catch return error.MetadataGroupMismatch;
        if (input == .managed_checkpoint_authority) {
            const ticket = input.managed_checkpoint_authority.ticket;
            if (group_id != ticket.metadata_group) return error.MetadataGroupMismatch;
            if (!std.mem.eql(u8, &incarnation, &ticket.identity.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        }
        if (input.schemaValidationLookup()) |lookup| {
            if (group_id != lookup.group) return error.MetadataGroupMismatch;
            if (!std.mem.eql(u8, &incarnation, &lookup.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        }
        if (input == .schema_validation_discover) {
            if (group_id != input.schema_validation_discover.group) return error.MetadataGroupMismatch;
            if (!std.mem.eql(u8, &incarnation, &input.schema_validation_discover.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        }
        if (input == .schema_validation_work) {
            if (group_id != input.schema_validation_work.group) return error.MetadataGroupMismatch;
            if (!std.mem.eql(u8, &incarnation, &input.schema_validation_work.metadata_incarnation)) return error.MetadataIncarnationMismatch;
        }
        if (input == .table_retirement_prepare) {
            const expected = std.fmt.bytesToHex(input.table_retirement_prepare.incarnation, .lower);
            if (!std.mem.eql(u8, &incarnation, &expected)) return error.MetadataIncarnationMismatch;
        }
        if (input == .schema_validation_prepare) {
            const expected = std.fmt.bytesToHex(input.schema_validation_prepare.guard.incarnation, .lower);
            if (!std.mem.eql(u8, &incarnation, &expected)) return error.MetadataIncarnationMismatch;
        }
        if (timing) |profile| {
            if (responseHeader(response, CatalogTiming.header)) |raw| profile.observe(raw);
        }
        return .{
            .metadata_group_id = group_id,
            .metadata_incarnation = incarnation,
            .sql_snapshot_version = if (input.requiresSqlSnapshotCapability()) sqlSnapshotVersion(response) else 0,
            .sql_scope_supersession_ready = input == .sql_prepared_read and std.mem.eql(u8, responseHeader(response, sql_scope_supersession_header) orelse "", "1"),
            .sql_sequence_decoder_ready = input == .sql_sequence_snapshot and std.mem.eql(u8, responseHeader(response, sql_sequence_decoder_header) orelse "", "1"),
            .body = try self.alloc.dupe(u8, response.body),
        };
    }

    pub fn readSchemaValidationOwnerControl(self: *MetadataHttpClient, base_uri: []const u8, request: @import("schema_validation/read.zig").OwnerReadRequest, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !std.json.Parsed(@import("schema_validation/read.zig").OwnerControlRead) {
        if (request.projection != .control) return error.InvalidGenerationPublication;
        const read = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = request }, remaining_ms, cancellation);
        defer read.deinit(self.alloc);
        var parsed = record_json.parseFromSlice(@import("schema_validation/read.zig").OwnerControlRead, self.alloc, read.body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidGenerationPublication,
        };
        errdefer parsed.deinit();
        try parsed.value.requireFor(request);
        return parsed;
    }

    pub fn readSchemaValidationOwnerInputs(self: *MetadataHttpClient, base_uri: []const u8, request: @import("schema_validation/read.zig").OwnerReadRequest, expected_digest: [32]u8, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        if (request.projection != .inputs or std.mem.allEqual(u8, &expected_digest, 0)) return error.InvalidGenerationPublication;
        const read = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = request }, remaining_ms, cancellation);
        errdefer read.deinit(self.alloc);
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        _ = try contract.inputParts(read.body);
        if (!std.mem.eql(u8, &contract.hash(read.body), &expected_digest)) return error.SchemaValidationJobChanged;
        return read.body;
    }

    pub fn readSchemaValidationReceipt(self: *MetadataHttpClient, base_uri: []const u8, request: @import("schema_validation/receipt.zig").Request, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !std.json.Parsed(@import("schema_validation/receipt.zig").Observation) {
        const read = try self.readSystemCatalog(base_uri, .{ .schema_validation_receipt_read = request }, remaining_ms, cancellation);
        defer read.deinit(self.alloc);
        var parsed = record_json.parseFromSlice(@import("schema_validation/receipt.zig").Observation, self.alloc, read.body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            else => return error.InvalidGenerationPublication,
        };
        errdefer parsed.deinit();
        _ = try parsed.value.isAcknowledged(request);
        return parsed;
    }

    pub fn readSchemaValidationRestoration(self: *MetadataHttpClient, base_uri: []const u8, lookup: @import("schema_validation/read.zig").Lookup, image: @import("schema_validation/read.zig").ImageIdentity, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !std.json.Parsed(?@import("schema_validation/read.zig").RestorationControl) {
        const response = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = .{ .lookup = lookup, .ordinal = 0, .projection = .parent, .source_image = image } }, remaining_ms, cancellation);
        defer response.deinit(self.alloc);
        var parsed = record_json.parseFromSlice(?@import("schema_validation/read.zig").RestorationControl, self.alloc, response.body, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidGenerationPublication;
        errdefer parsed.deinit();
        if (parsed.value) |value| try value.requireFor(lookup, image);
        return parsed;
    }

    pub fn readSchemaValidationRecoveryInputs(self: *MetadataHttpClient, base_uri: []const u8, parent: @import("schema_validation/parent.zig").Request, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        try parent.validate();
        const response = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = .{ .lookup = parent.lookup, .ordinal = parent.ordinal, .projection = .recovery_inputs, .source_image = try parent.image() } }, remaining_ms, cancellation);
        errdefer response.deinit(self.alloc);
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        _ = try contract.inputParts(response.body);
        if (!std.mem.eql(u8, &contract.hash(response.body), &parent.signed.value.binding.inputs)) return error.SchemaValidationJobChanged;
        return response.body;
    }

    pub fn readSchemaValidationReplay(self: *MetadataHttpClient, base_uri: []const u8, lookup: @import("schema_validation/read.zig").Lookup, address: @import("schema_validation/read.zig").OwnerAddress, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) !std.json.Parsed(?@import("schema_validation/read.zig").ReplayControl) {
        const response = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = .{ .lookup = lookup, .ordinal = 0, .projection = .replay, .source_owner = address } }, remaining_ms, cancellation);
        defer response.deinit(self.alloc);
        var parsed = record_json.parseFromSlice(?@import("schema_validation/read.zig").ReplayControl, self.alloc, response.body, .{ .allocate = .alloc_always, .ignore_unknown_fields = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidGenerationPublication;
        errdefer parsed.deinit();
        if (parsed.value) |value| try value.requireFor(lookup, address);
        return parsed;
    }

    pub fn readSchemaValidationReplayInputs(self: *MetadataHttpClient, base_uri: []const u8, control: @import("schema_validation/read.zig").ReplayControl, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        const lookup = @import("schema_validation/read.zig").Lookup.fromHead(control.head);
        const address = @import("schema_validation/read.zig").OwnerAddress.fromBinding(control.owner.binding);
        try control.requireFor(lookup, address);
        const response = try self.readSystemCatalog(base_uri, .{ .schema_validation_owner_read = .{ .lookup = lookup, .ordinal = control.owner.ordinal, .projection = .replay_inputs, .source_owner = address } }, remaining_ms, cancellation);
        errdefer response.deinit(self.alloc);
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        _ = try contract.inputParts(response.body);
        if (!std.mem.eql(u8, &contract.hash(response.body), &control.owner.binding.inputs)) return error.SchemaValidationJobChanged;
        return response.body;
    }

    /// One raw binary command, one attempt. A successful HTTP response is not
    /// acceptance until its durable observation matches the retained command.
    pub fn submitSchemaValidationControlled(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, remaining_ms: u32, setting_admin: bool, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        return self.submitSchemaValidationWithControl(base_uri, command, remaining_ms, setting_admin, .{ .cancellation = cancellation });
    }
    fn submitSchemaValidationWithControl(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, remaining_ms: u32, setting_admin: bool, control: CatalogControl) ![]u8 {
        const cancellation = control.cancellation;
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        if (remaining_ms == 0) return error.Timeout;
        const grant = try self.prepareSchemaValidationGrant(command, setting_admin);
        defer self.alloc.free(grant);
        var delivery: http_common.RequestDeliveryTracker = .{};
        // This call just minted the grant. Do not hash a potentially large
        // binary admission again merely to verify our own fresh signature.
        return self.submitSchemaValidationGranted(base_uri, command, grant, remaining_ms, setting_admin, cancellation, &delivery, false, control.submitted);
    }

    /// Preparation has no external side effects. A durable producer must save
    /// this EXACT body-bound grant before submitting; recovery must never mint
    /// a new one for an uncertain operation. Full command decoding remains on
    /// submission so large binary admission inputs are parsed only once.
    pub fn prepareSchemaValidationGrant(self: *MetadataHttpClient, command: []const u8, setting_admin: bool) ![]u8 {
        const ledger = @import("schema_validation/ledger.zig");
        if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
        if (setting_admin != ledger.requiresAdmissionAuthority(command)) return error.Forbidden;
        const authority = @import("../system_catalog/setting_authority.zig");
        return authority.sign(self.alloc, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, if (setting_admin) .admin else .read, command, self.settingGrantSeconds());
    }

    /// Uses a previously persisted grant without refreshing or rebinding it.
    /// `delivery` records transport provenance, not metadata acceptance. Only
    /// an exact durable receipt proves acceptance; absence is still unknown.
    pub fn submitSchemaValidationWithGrantControlled(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, grant: []const u8, remaining_ms: u32, setting_admin: bool, cancellation: ?*const http_common.RequestCancellation, delivery: *http_common.RequestDeliveryTracker) ![]u8 {
        return self.submitSchemaValidationGranted(base_uri, command, grant, remaining_ms, setting_admin, cancellation, delivery, true, null);
    }

    fn submitSchemaValidationGranted(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, grant: []const u8, remaining_ms: u32, setting_admin: bool, cancellation: ?*const http_common.RequestCancellation, delivery: *http_common.RequestDeliveryTracker, verify_grant: bool, submitted: ?*bool) ![]u8 {
        delivery.markNotSent();
        const ledger = @import("schema_validation/ledger.zig");
        const receipts = @import("schema_validation/receipt.zig");
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        if (remaining_ms == 0) return error.Timeout;
        if (command.len == 0 or command.len > ledger.max_command_bytes) return error.InvalidGenerationPublication;
        if (setting_admin != ledger.requiresAdmissionAuthority(command)) return error.Forbidden;
        const authority = @import("../system_catalog/setting_authority.zig");
        if (verify_grant) {
            if (grant.len > 256) return error.Forbidden;
            // Authenticate recovered bytes before allocating/parsing them.
            try authority.verify(self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, if (setting_admin) .admin else .read, command, self.settingGrantSeconds(), grant);
        }
        var parsed = ledger.parseCommand(self.alloc, command) catch |err| return if (err == error.OutOfMemory) err else error.InvalidGenerationPublication;
        defer parsed.deinit();
        _ = try ledger.commandLookup(parsed.value);
        const bytes = try self.executeLifecycleSubmission(base_uri, routes.Routes.internal_schema_validation, command, grant, remaining_ms, cancellation, delivery, 16 * 1024, submitted);
        defer self.alloc.free(bytes);
        var observed = record_json.parseFromSlice(receipts.Observation, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer observed.deinit();
        const expected = ledger.commandReceipt(parsed.value, observed.value.head orelse return error.MetadataMutationOutcomeUnknown) catch return error.MetadataMutationOutcomeUnknown;
        if (!(observed.value.isAcknowledged(expected) catch return error.MetadataMutationOutcomeUnknown)) return error.MetadataMutationOutcomeUnknown;
        return self.alloc.dupe(u8, bytes) catch return error.MetadataMutationOutcomeUnknown;
    }

    fn submitQueryPopulationJob(self: *MetadataHttpClient, base_uri: []const u8, request: @import("query_population_job.zig").Request, remaining_ms: u32, setting_admin: bool, control: CatalogControl) ![]u8 {
        const wire = @import("query_population_job.zig");
        if (!setting_admin) return error.Forbidden;
        if (remaining_ms == 0) return error.Timeout;
        try request.validate(self.alloc);
        const command = try record_json.valueAlloc(self.alloc, request, .{});
        defer self.alloc.free(command);
        if (command.len > wire.max_command_bytes) return error.CatalogCommandTooLarge;
        const authority = @import("../system_catalog/setting_authority.zig");
        const grant = try authority.sign(self.alloc, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, .admin, command, self.settingGrantSeconds());
        defer self.alloc.free(grant);
        var local_delivery: http_common.RequestDeliveryTracker = .{};
        return self.executeLifecycleSubmission(base_uri, routes.Routes.internal_query_population_job, command, grant, remaining_ms, control.cancellation, &local_delivery, wire.max_response_bytes, control.submitted);
    }

    fn executeLifecycleSubmission(self: *MetadataHttpClient, base_uri: []const u8, path: []const u8, command: []const u8, grant: []const u8, remaining_ms: u32, cancellation: ?*const http_common.RequestCancellation, delivery: *http_common.RequestDeliveryTracker, max_response_bytes: usize, submitted: ?*bool) ![]u8 {
        const budget_ms = @min(remaining_ms, raft_mutation_forwarding.max_remaining_ms, default_request_timeout_ms);
        if (budget_ms == 0) return error.Timeout;
        const start = platform_time.monotonicNs();
        var transport_error: ?anyerror = null;
        var status: ?u16 = null;
        var possible_submission = false;
        errdefer if (possible_submission) {
            const now = platform_time.monotonicNs();
            if (lifecycle_delivery_diagnostics.admit(now))
                std.log.warn("catalog lifecycle reply unresolved route={s} budget_ms={d} elapsed_ms={d} http_status={?d} transport={s}", .{
                    path, budget_ms, (now -| start) / std.time.ns_per_ms, status, if (transport_error) |cause| @errorName(cause) else "received",
                });
        };
        defer if (possible_submission) if (submitted) |observed| {
            observed.* = true;
        };
        const authority = @import("../system_catalog/setting_authority.zig");
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        var remaining_buf: [10]u8 = undefined;
        const headers = [_]http_common.RequestHeader{
            .{ .name = routes.Routes.raft_mutation_remaining_ms_header, .value = try std.fmt.bufPrint(&remaining_buf, "{d}", .{lifecycleOwnerBudget(budget_ms)}) },
            .{ .name = routes.Routes.raft_mutation_forwards_remaining_header, .value = "0" },
            .{ .name = routes.Routes.raft_mutation_campaign_allowed_header, .value = "false" },
            .{ .name = authority.header_name, .value = grant },
        };
        possible_submission = true;
        delivery.markUnknown();
        var response = internal_service_auth.executeRequest(self.alloc, self.executor, .{
            .method = .POST,
            .uri = uri,
            .headers = &headers,
            .body = command,
            .content_type = "application/octet-stream",
            .timeout_ms = budget_ms,
            .delivery_tracker = delivery,
            .cancellation = cancellation,
            .max_response_bytes = max_response_bytes,
        }, self.internal_service) catch |err| {
            transport_error = err;
            if (write_outcome.transportFailure(delivery.load(), err).mayResubmit()) {
                possible_submission = false;
                delivery.markNotSent();
                return error.RaftMutationRequestNotSent;
            }
            return error.MetadataMutationOutcomeUnknown;
        };
        defer response.deinit(self.alloc);
        status = response.status;
        const outcome = catalogMutationOutcome(response, &possible_submission) catch |err| {
            if (err == error.RaftMutationRequestNotSent) delivery.markNotSent();
            return err;
        };
        if (response.status == 503 and std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_applied)) {
            possible_submission = false;
            return error.MetadataMutationNotApplied;
        }
        if (std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed)) {
            possible_submission = false;
            if (std.mem.eql(u8, path, routes.Routes.internal_query_population_job)) {
                if (@import("query_population_job.zig").definiteHttpFailure(response.status, response.body)) |err| return err;
            }
            if (std.mem.eql(u8, path, routes.Routes.internal_scope_retirement)) {
                if (@import("retirement/scope/wire.zig").definiteHttpFailure(response.status, response.body)) |err| return err;
            }
            if (@import("schema_validation/read.zig").ownerReadHttpFailure(response.status, response.body)) |err| return err;
            // catalog_rpc emits a generic authority response on preflight
            // and a typed one when the handler rejected before proposing.
            // A status, body or broad retry header alone is never proof.
            if (@import("authority.zig").isAuthorityUnavailable(response.status, response.body)) return error.NotLeader;
            possible_submission = true;
            return error.MetadataMutationOutcomeUnknown;
        }
        if (response.status < 200 or response.status >= 300 or !std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_committed)) return error.MetadataMutationOutcomeUnknown;
        const content_type = responseHeader(response, "content-type") orelse return error.MetadataMutationOutcomeUnknown;
        if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, std.mem.sliceTo(content_type, ';'), " \t"), "application/json")) return error.MetadataMutationOutcomeUnknown;
        if (response.body.len == 0 or response.body.len > max_response_bytes) return error.MetadataMutationOutcomeUnknown;
        return self.alloc.dupe(u8, response.body) catch return error.MetadataMutationOutcomeUnknown;
    }

    fn submitScopeRetirementWithControl(self: *MetadataHttpClient, base_uri: []const u8, request: @import("retirement/scope/wire.zig").Request, remaining_ms: u32, setting_admin: bool, control: CatalogControl) ![]u8 {
        const wire = @import("retirement/scope/wire.zig");
        if (!setting_admin) return error.Forbidden;
        if (remaining_ms == 0) return error.Timeout;
        if (control.cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        const command = try request.encodeAlloc(self.alloc);
        defer self.alloc.free(command);
        const group = switch (request.operation) {
            inline .reserve, .reserve_lost_temporary => |manifest| manifest.metadata_group_id,
            inline .cancel, .drain, .child_ready, .source_lost, .publish => |progress| progress.lookup.group,
        };
        var input = try wire.Input.parse(self.alloc, group, command);
        defer input.deinit();
        const authority = @import("../system_catalog/setting_authority.zig");
        const grant = try authority.sign(self.alloc, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, .admin, command, self.settingGrantSeconds());
        defer self.alloc.free(grant);
        var delivery: http_common.RequestDeliveryTracker = .{};
        const bytes = try self.executeLifecycleSubmission(base_uri, routes.Routes.internal_scope_retirement, command, grant, remaining_ms, control.cancellation, &delivery, 16384, control.submitted);
        errdefer self.alloc.free(bytes);
        var observed = record_json.parseFromSlice(wire.Observation, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer observed.deinit();
        observed.value.requireFor(input.query) catch return error.MetadataMutationOutcomeUnknown;
        if (observed.value.outcome == null) return error.MetadataMutationOutcomeUnknown;
        return bytes;
    }

    pub fn submitTableRetirementControlled(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, remaining_ms: u32, setting_admin: bool, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        return self.submitTableRetirementWithControl(base_uri, command, remaining_ms, setting_admin, .{ .cancellation = cancellation });
    }
    fn submitTableRetirementWithControl(self: *MetadataHttpClient, base_uri: []const u8, command: []const u8, remaining_ms: u32, setting_admin: bool, control: CatalogControl) ![]u8 {
        const cancellation = control.cancellation;
        if (!setting_admin) return error.Forbidden;
        if (remaining_ms == 0) return error.Timeout;
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        var input = try @import("retirement/table/ledger.zig").Input.parse(self.alloc, command);
        defer input.deinit();
        const expected = try @import("retirement/table/receipt.zig").Request.fromInput(&input);
        const authority = @import("../system_catalog/setting_authority.zig");
        const grant = try authority.sign(self.alloc, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, .admin, command, self.settingGrantSeconds());
        defer self.alloc.free(grant);
        var delivery: http_common.RequestDeliveryTracker = .{};
        const bytes = try self.executeLifecycleSubmission(base_uri, routes.Routes.internal_table_retirement, command, grant, remaining_ms, cancellation, &delivery, 32768, control.submitted);
        errdefer self.alloc.free(bytes);
        var observed = record_json.parseFromSlice(@import("retirement/table/receipt.zig").Observation, self.alloc, bytes, .{}) catch return error.MetadataMutationOutcomeUnknown;
        defer observed.deinit();
        observed.value.requireFor(expected) catch return error.MetadataMutationOutcomeUnknown;
        if (!observed.value.accepted) return error.MetadataMutationOutcomeUnknown;
        return bytes;
    }

    pub fn forwardSystemCatalog(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, forwarding: raft_mutation_forwarding.Context, setting_admin: bool) ![]u8 {
        return self.forwardSystemCatalogWithControl(base_uri, input, forwarding, setting_admin, .{});
    }
    pub const CatalogControl = struct {
        cancellation: ?*const http_common.RequestCancellation = null,
        submitted: ?*bool = null,
    };
    pub fn forwardSystemCatalogControlled(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, forwarding: raft_mutation_forwarding.Context, setting_admin: bool, cancellation: ?*const http_common.RequestCancellation) ![]u8 {
        return self.forwardSystemCatalogWithControl(base_uri, input, forwarding, setting_admin, .{ .cancellation = cancellation });
    }
    pub fn forwardSystemCatalogObserved(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, forwarding: raft_mutation_forwarding.Context, setting_admin: bool, submitted: ?*bool) ![]u8 {
        return self.forwardSystemCatalogWithControl(base_uri, input, forwarding, setting_admin, .{ .submitted = submitted });
    }
    pub fn forwardSystemCatalogWithControl(self: *MetadataHttpClient, base_uri: []const u8, input: @import("../system_catalog/server_call.zig").Call, forwarding: raft_mutation_forwarding.Context, setting_admin: bool, control: CatalogControl) ![]u8 {
        const cancellation = control.cancellation;
        switch (input.wire()) {
            .population_job => return self.submitQueryPopulationJob(base_uri, input.query_population_job, forwarding.remaining_ms, setting_admin, control),
            .schema_validation => return self.submitSchemaValidationWithControl(base_uri, input.schema_validation_submit, forwarding.remaining_ms, setting_admin, control),
            .table_retirement => return self.submitTableRetirementWithControl(base_uri, input.table_retirement_submit, forwarding.remaining_ms, setting_admin, control),
            .scope_retirement => return self.submitScopeRetirementWithControl(base_uri, input.scope_retirement_submit, forwarding.remaining_ms, setting_admin, control),
            .store_bound => return error.InitialFkRetirementNotActivated,
            .catalog => {},
        }
        if (input.isSchemaValidationCall()) return (try self.readSystemCatalog(base_uri, input, forwarding.remaining_ms, cancellation)).body;
        if (cancellation) |value| if (value.isCancelled()) return error.Cancelled;
        var possible_submission = false;
        defer if (possible_submission) if (control.submitted) |observed| {
            observed.* = true;
        };
        if (input.requiresAdministrativeGrant() != setting_admin) return error.Forbidden;
        // Charge encoding and authority setup to the same attempt as delivery.
        // The caller has already accounted for earlier routing and discovery.
        const budget: RequestBudget = .{
            .deadline_ns = platform_time.monotonicNs() +| @as(u64, @min(raft_mutation_forwarding.max_remaining_ms, forwarding.remaining_ms)) * std.time.ns_per_ms,
            .cancellation = cancellation,
        };
        const body = try record_json.valueAlloc(self.alloc, input, .{});
        defer self.alloc.free(body);
        if (body.len > system_catalog.max_command_bytes) return error.CatalogCommandTooLarge;
        const uri = try join(self.alloc, base_uri, "/internal/v1/system-catalog");
        defer self.alloc.free(uri);
        var remaining_buf: [10]u8 = undefined;
        var forwards_buf: [3]u8 = undefined;
        const authority = @import("../system_catalog/setting_authority.zig");
        const grant = if (setting_admin or input.requiresSettingAuthorityReadGrant()) try authority.sign(self.alloc, self.setting_authority_secret orelse return error.SettingAuthorityUnavailable, self.setting_authority_issuer orelse return error.SettingAuthorityUnavailable, if (setting_admin) .admin else .read, body, self.settingGrantSeconds()) else null;
        defer if (grant) |value| self.alloc.free(value);
        var delivery: http_common.RequestDeliveryTracker = .{};
        // A compare or backup write can return a tiny acknowledgment, but
        // the executor must also be able to read the complete refusal proof.
        const success_limit = catalogResponseLimit(input);
        const wire_limit = if (success_limit) |limit| @max(
            limit,
            dispatch_rejection.len,
            routes.Routes.mutation_not_applied_message.len,
            routes.Routes.topology_command_too_large_message.len,
        ) else null;
        var request = try applyRequestBudget(.{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
            .delivery_tracker = &delivery,
            .max_response_bytes = wire_limit,
        }, budget);
        // Leave time for the authenticated refusal to reach the sender.
        // A transport timeout after a possible proposal is still ambiguous.
        const transport_ms = request.timeout_ms.?;
        const owner_ms = if (input.isMutation()) lifecycleOwnerBudget(transport_ms) else transport_ms;
        const headers = [_]http_common.RequestHeader{
            .{ .name = routes.Routes.raft_mutation_remaining_ms_header, .value = try std.fmt.bufPrint(&remaining_buf, "{d}", .{owner_ms}) },
            .{ .name = routes.Routes.raft_mutation_forwards_remaining_header, .value = try std.fmt.bufPrint(&forwards_buf, "{d}", .{forwarding.forwards_remaining}) },
            .{ .name = routes.Routes.raft_mutation_campaign_allowed_header, .value = if (forwarding.campaign_allowed) "true" else "false" },
            .{ .name = authority.header_name, .value = grant orelse "" },
        };
        request.headers = &headers;
        possible_submission = true;
        var response = internal_service_auth.executeRequest(self.alloc, self.executor, request, self.internal_service) catch |err| {
            if (write_outcome.transportFailure(delivery.load(), err).mayResubmit()) {
                possible_submission = false;
                return error.RaftMutationRequestNotSent;
            }
            if (input == .transaction_session_compare) std.log.debug("transaction session compare delivery uncertain budget_ms={} owner_ms={} err={s}", .{ transport_ms, owner_ms, @errorName(err) });
            return error.MetadataMutationOutcomeUnknown;
        };
        defer response.deinit(self.alloc);
        const outcome = catalogMutationOutcome(response, &possible_submission) catch |err| {
            if (input == .transaction_session_compare) std.log.debug("transaction session compare missing outcome status={} bytes={}", .{ response.status, response.body.len });
            return err;
        };
        if (std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_unknown)) {
            if (input == .transaction_session_compare) std.log.debug("transaction session compare owner reported unknown status={} bytes={}", .{ response.status, response.body.len });
            return error.MetadataMutationOutcomeUnknown;
        }
        if (response.status >= 200 and response.status < 300 and std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_committed)) {
            if (success_limit) |limit| if (response.body.len > limit) return error.MetadataMutationOutcomeUnknown;
            return self.alloc.dupe(u8, response.body);
        }
        if (input == .resolver_authority_mutate and response.status == 409 and std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_applied)) {
            inline for (.{ error.CatalogGenerationChanged, error.ResolverCurationConflict }) |conflict| {
                if (std.mem.eql(u8, response.body, @errorName(conflict))) {
                    possible_submission = false;
                    return conflict;
                }
            }
        }
        if (response.status == 503 and std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_applied)) {
            possible_submission = false;
            return error.MetadataMutationNotApplied;
        }
        if (!std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed)) return error.MetadataMutationOutcomeUnknown;
        possible_submission = false; // Authenticated owner proved non-admission.
        if (input == .backup_cohort_write) {
            // A failed preflight and a lost observation after proposal can
            // name the same conflict. Only the former reached this branch.
            inline for (.{ error.InvalidBackupCohort, error.BackupCohortChanged }) |refusal| {
                if (response.status == system_catalog.httpStatus(refusal) and std.mem.eql(u8, response.body, @errorName(refusal)))
                    return refusal;
            }
        }
        if (input == .prepare_native_primary_create or input == .prepare_native_primary_mounts or input == .publish_native_primary_routes or input == .confirm_native_restore_range or input == .publish_native_restore_table) {
            inline for (.{ error.StorageOwnerAdmissionPending, error.StoreRootEnrollmentChanged, error.InvalidNativePrimaryReadiness, error.RestoreJobFenced }) |err| {
                if (response.status == system_catalog.httpStatus(err) and std.mem.eql(u8, response.body, @errorName(err)))
                    return err;
            }
        }
        if ((input == .start_managed_checkpoint_policy or input == .change_managed_checkpoint) and response.status == 503 and
            std.mem.eql(u8, response.body, "CheckpointLeaderUnavailable")) return error.CheckpointLeaderUnavailable;
        if (input == .change_managed_checkpoint and response.status == 503 and
            std.mem.eql(u8, response.body, "CatalogPublicationProofPending")) return error.CatalogPublicationProofPending;
        if ((input == .start_managed_checkpoint_policy or input == .activate_managed_checkpoint_policy or input == .change_managed_checkpoint) and response.status == 400) {
            if (std.mem.eql(u8, response.body, "InvalidCheckpointVerifier")) return error.InvalidCheckpointVerifier;
            if (std.mem.eql(u8, response.body, "InvalidCheckpointActivation")) return error.InvalidCheckpointActivation;
        }
        if ((input == .start_managed_checkpoint_policy or input == .activate_managed_checkpoint_policy or input == .change_managed_checkpoint) and response.status == 409) {
            if (std.mem.eql(u8, response.body, "CheckpointActivationChanged")) return error.CheckpointActivationChanged;
            if (std.mem.eql(u8, response.body, "CheckpointPolicyAlreadyActivated")) return error.CheckpointPolicyAlreadyActivated;
            if (std.mem.eql(u8, response.body, "IncompleteCheckpointActivation")) return error.IncompleteCheckpointActivation;
        }
        // Older catalog handlers reported the same definite loss as a 500
        // with this body and a not-proposed acknowledgement.
        if (response.status == 500 and std.mem.eql(u8, response.body, "MetadataMutationNotApplied")) return error.MetadataMutationNotApplied;
        if (input == .policy_definition_mutate or input == .policy_publication_begin or input == .policy_publication_mutate) {
            // These diagnostics are definite only with the authenticated
            // not-proposed acknowledgement above. A matching error body on
            // an ambiguous response must never authorize resubmission.
            if (response.status == 426 and std.mem.eql(u8, response.body, "RowPolicyUnsupported")) return error.RowPolicyUnsupported;
            if (response.status == 409 and std.mem.eql(u8, response.body, "RowPolicyCatalogChanged")) return error.RowPolicyCatalogChanged;
            if (response.status == 400 and std.mem.eql(u8, response.body, "InvalidRowPolicyPublication")) return error.InvalidRowPolicyPublication;
            if (response.status == 400 and std.mem.eql(u8, response.body, "InvalidRowPolicyRecord")) return error.InvalidRowPolicyRecord;
        }
        if (input.isRelationalIndexOwnerCall()) if (@import("relational_index/publication.zig").ownerAckHttpFailure(response.status, response.body)) |err| return err;
        if (system_catalog.definiteNamingError(response.status, response.body)) |err| return err;
        if (input == .sql_catalog_mutate and input.sql_catalog_mutate.sql_publication_ddl != null) {
            if (response.status == 409 and std.mem.eql(u8, response.body, "StoreRootEnrollmentChanged"))
                return error.StoreRootEnrollmentChanged;
            if (response.status == 503 and std.mem.eql(u8, response.body, "CatalogPublicationProofPending"))
                return error.CatalogPublicationProofPending;
        }
        return switch (response.status) {
            400 => if (input == .store_root_enroll and std.mem.eql(u8, response.body, "InvalidStoreRootEnrollment"))
                error.InvalidStoreRootEnrollment
            else
                error.InvalidCatalogMutation,
            403 => error.Forbidden,
            404 => error.CatalogNotFound,
            405 => if ((input == .relation_replace or input == .relation_schema_mutate or input == .relation_description_mutate) and std.mem.eql(u8, response.body, "ExtensionOwnedObject"))
                error.ExtensionOwnedObject
            else
                error.TableTopologyProtocolUpgradeRequired,
            409 => if (std.mem.eql(u8, response.body, "ResolverCurationConflict"))
                error.ResolverCurationConflict
            else if (std.mem.eql(u8, response.body, "ConstraintRetirementRequired"))
                error.ConstraintRetirementRequired
            else if (std.mem.eql(u8, response.body, "TableTransitionActive"))
                error.TableTransitionActive
            else if ((input == .store_root_enroll or input == .store_root_enrollment_status or input == .managed_table_file or input == .change_managed_checkpoint) and std.mem.eql(u8, response.body, "StoreRootEnrollmentChanged"))
                error.StoreRootEnrollmentChanged
            else if (input == .store_root_enroll and std.mem.eql(u8, response.body, "StoreRootHasRaftPlacements"))
                error.StoreRootHasRaftPlacements
            else
                error.CatalogGenerationChanged,
            413 => if (input == .policy_definition_mutate and std.mem.eql(u8, response.body, "RowPolicyLimitExceeded"))
                error.RowPolicyLimitExceeded
            else
                error.CatalogCommandTooLarge,
            426 => error.TableTopologyProtocolUpgradeRequired,
            503 => if (std.mem.eql(u8, response.body, @errorName(error.UnsupportedOperation)))
                error.UnsupportedOperation
            else
                error.NotLeader,
            else => error.MetadataMutationOutcomeUnknown,
        };
    }

    pub fn forwardTableMutation(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        kind: routes.TableMutationKind,
        table_name: []const u8,
        definition_json: ?[]const u8,
        forwarding: raft_mutation_forwarding.Context,
    ) !void {
        var result = try self.forwardTableMutationResult(
            base_uri,
            kind,
            .{ .name = table_name },
            definition_json,
            forwarding,
        );
        if (result == .drop_table) result.drop_table.deinit(self.alloc);
    }

    pub fn forwardTableCreateWithReceipt(self: *MetadataHttpClient, base_uri: []const u8, name: []const u8, definition_json: []const u8, forwarding: raft_mutation_forwarding.Context) !?topology_protocol.CreateReceipt {
        return (try self.forwardTableMutationResult(base_uri, .create_table, .{ .name = name }, definition_json, forwarding)).create_table;
    }

    pub fn forwardTableDropMutationExact(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        forwarding: raft_mutation_forwarding.Context,
    ) !topology_protocol.DropResult {
        return self.forwardBoundTableDrop(base_uri, .{ .name = table_name }, forwarding);
    }

    pub fn forwardBoundTableDrop(self: *MetadataHttpClient, base_uri: []const u8, target: topology_protocol.DropTarget, forwarding: raft_mutation_forwarding.Context) !topology_protocol.DropResult {
        return (try self.forwardTableMutationResult(
            base_uri,
            .drop_table,
            target,
            null,
            forwarding,
        )).drop_table;
    }

    const ForwardedMutationResult = union(routes.TableMutationKind) {
        create_table: ?topology_protocol.CreateReceipt,
        drop_table: topology_protocol.DropResult,
    };

    fn forwardTableMutationResult(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        kind: routes.TableMutationKind,
        target: topology_protocol.DropTarget,
        definition_json: ?[]const u8,
        forwarding: raft_mutation_forwarding.Context,
    ) !ForwardedMutationResult {
        const table_name = target.name;
        if (kind == .drop_table) try tables_api.validateInternalTableMutationName(table_name) else try tables_api.validateTableMutationName(table_name);
        const body = try record_json.valueAlloc(self.alloc, routes.ForwardedTableMutation{
            .protocol_version = if (target.expected_table_id != null) routes.Routes.bound_drop_protocol_version else routes.Routes.table_mutation_protocol_version,
            .expected_table_id = target.expected_table_id,
            .creation_fence = target.creation_fence,
            .kind = kind,
            .table_name = table_name,
            .definition_json = definition_json,
        }, .{ .emit_null_optional_fields = false });
        defer self.alloc.free(body);
        if (body.len > tables_api.max_table_create_transport_bytes)
            return error.CreateTableRequestTooLarge;
        const uri = try join(self.alloc, base_uri, routes.Routes.internal_forwarded_table_mutation);
        defer self.alloc.free(uri);

        var remaining_buf: [10]u8 = undefined;
        var forwards_buf: [3]u8 = undefined;
        const request_headers = [_]http_common.RequestHeader{
            .{
                .name = routes.Routes.raft_mutation_remaining_ms_header,
                .value = try std.fmt.bufPrint(&remaining_buf, "{d}", .{forwarding.remaining_ms}),
            },
            .{
                .name = routes.Routes.raft_mutation_forwards_remaining_header,
                .value = try std.fmt.bufPrint(&forwards_buf, "{d}", .{forwarding.forwards_remaining}),
            },
            .{
                .name = routes.Routes.raft_mutation_campaign_allowed_header,
                .value = if (forwarding.campaign_allowed) "true" else "false",
            },
        };
        var delivery_tracker: http_common.RequestDeliveryTracker = .{};
        var resp = internal_service_auth.executeRequest(self.alloc, self.executor, .{
            .method = .POST,
            .uri = uri,
            .headers = &request_headers,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = @min(default_request_timeout_ms, forwarding.remaining_ms),
            .delivery_tracker = &delivery_tracker,
        }, self.internal_service) catch |err| {
            const delivery = delivery_tracker.load();
            if (write_outcome.transportFailure(delivery, err).mayResubmit()) {
                return error.RaftMutationRequestNotSent;
            }
            return error.MetadataMutationOutcomeUnknown;
        };
        defer resp.deinit(self.alloc);
        const outcome_header = try uniqueMutationOutcome(resp);
        if (outcome_header == null) {
            // An older metadata leader does not serve this versioned internal
            // route. A completed 404/405 response proves the handler never
            // admitted the mutation, so report an upgrade gate rather than an
            // ambiguous outcome that tells users to investigate committed
            // state. Logical handler errors always carry the outcome header.
            if (resp.status == 404 or resp.status == 405 or resp.status == 426)
                return error.TableTopologyProtocolUpgradeRequired;
            return error.MetadataMutationOutcomeUnknown;
        }
        // A committed replacement at the receipt position proves the atomic
        // command cannot apply. Older peers do not recognize this outcome and
        // conservatively retain ambiguity; never label it not-proposed.
        if (resp.status == 503 and std.mem.eql(u8, outcome_header.?, routes.Routes.raft_mutation_outcome_not_applied))
            return error.MetadataMutationNotApplied;
        const outcome = raft_mutation_forwarding.parseOutcome(
            outcome_header,
            routes.Routes.raft_mutation_outcome_not_proposed,
            routes.Routes.raft_mutation_outcome_unknown,
            routes.Routes.raft_mutation_outcome_committed,
            "committed-visibility-pending-v1",
            "committed-repair-required-v1",
        ) orelse return error.MetadataMutationOutcomeUnknown;
        if (outcome == .not_proposed and resp.status == 503) return error.NotLeader;
        if (outcome == .not_proposed and resp.status == 413)
            return if (kind == .create_table)
                error.CreateTableRequestTooLarge
            else
                error.MetadataTopologyCommandTooLarge;
        if (outcome == .not_proposed and resp.status == 426)
            return error.TableTopologyProtocolUpgradeRequired;
        if (outcome == .committed and kind == .create_table and resp.status == 201) {
            // Released peers can acknowledge a create without a receipt.
            const encoded = (resp.singleHeader(routes.Routes.table_creation_receipt_header) catch return error.MetadataMutationOutcomeUnknown) orelse
                return .{ .create_table = null };
            var fields = std.mem.splitScalar(u8, encoded, ':');
            if (!std.mem.eql(u8, fields.first(), "v1")) return error.MetadataMutationOutcomeUnknown;
            var parts: [2]u64 = undefined;
            for (&parts) |*value| {
                const field = fields.next() orelse return error.MetadataMutationOutcomeUnknown;
                if (field.len == 0 or field[0] == '0') return error.MetadataMutationOutcomeUnknown;
                for (field) |byte| if (!std.ascii.isDigit(byte)) return error.MetadataMutationOutcomeUnknown;
                value.* = std.fmt.parseUnsigned(u64, field, 10) catch return error.MetadataMutationOutcomeUnknown;
            }
            if (fields.next() != null) return error.MetadataMutationOutcomeUnknown;
            return .{ .create_table = .{ .table_id = parts[0], .fence = .{ .transition = parts[1] } } };
        }
        if (outcome == .committed and kind == .drop_table and resp.status == 200) {
            const WireResult = struct {
                table_id: u64,
                expected_transition_generation: u64,
            };
            var parsed = record_json.parseFromSlice(
                WireResult,
                self.alloc,
                resp.body,
                .{ .allocate = .alloc_always, .ignore_unknown_fields = true },
            ) catch return error.MetadataMutationOutcomeUnknown;
            defer parsed.deinit();
            target.check(parsed.value.table_id) catch return error.MetadataMutationOutcomeUnknown;
            if (target.creation_fence) |fence| if (fence == .transition and
                fence.transition != parsed.value.expected_transition_generation)
                return error.MetadataMutationOutcomeUnknown;
            return .{ .drop_table = .{
                .table_id = parsed.value.table_id,
                .expected_transition_generation = parsed.value.expected_transition_generation,
                .group_ids = try self.alloc.alloc(u64, 0),
            } };
        }
        // Status text alone cannot certify rejection after possible admission.
        if (outcome != .not_proposed) return error.MetadataMutationOutcomeUnknown;
        return switch (resp.status) {
            400 => if (kind == .create_table) error.InvalidCreateTableRequest else error.InvalidTableName,
            404 => error.TableNotFound,
            405 => error.UnsupportedOperation,
            409 => if (std.mem.eql(u8, resp.body, "ResolverCurationConflict"))
                error.ResolverCurationConflict
            else if (kind == .create_table)
                error.TableAlreadyExists
            else if (responseHeader(resp, routes.Routes.table_mutation_error_header)) |value|
                if (std.mem.eql(u8, value, routes.Routes.table_mutation_error_binding_changed))
                    error.TableDropBindingChanged
                else if (std.mem.eql(u8, value, routes.Routes.table_mutation_error_extension_owned))
                    error.ExtensionOwnedObject
                else if (std.mem.eql(u8, value, routes.Routes.table_mutation_error_constraint_retirement))
                    error.ConstraintRetirementRequired
                else
                    error.TableTransitionActive
            else
                error.TableTransitionActive,
            else => error.MetadataMutationOutcomeUnknown,
        };
    }

    pub fn updateSchema(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        schema_json: []const u8,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            routes.Routes.internal_table_schema_suffix,
        });
        defer self.alloc.free(path);
        try self.requestLifecycleMutation(void, base_uri, .PUT, path, schema_json, error.InvalidSchemaUpdateRequest, error.TableNotFound, error.TableTransitionActive);
    }

    pub fn mutateSchema(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        mode: tables_api.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !tables_api.SchemaMutationResult {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            routes.Routes.internal_table_schema_mutation_suffix,
        });
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var expected_buf: [16]u8 = undefined;
        const expected_text = if (expected_version) |version|
            try std.fmt.bufPrint(&expected_buf, "{d}", .{version})
        else
            null;
        var headers_buf: [2]http_common.RequestHeader = undefined;
        var header_count: usize = 1;
        headers_buf[0] = .{
            .name = "X-Antfly-Schema-Mutation-Mode",
            .value = if (mode == .replace) "replace" else "merge-patch",
        };
        if (expected_text) |value| {
            headers_buf[1] = .{ .name = "X-Antfly-Expected-Schema-Version", .value = value };
            header_count = 2;
        }

        var resp = try self.executeTableMutationOnce(.{
            .method = .POST,
            .uri = uri,
            .headers = headers_buf[0..header_count],
            .body = body,
            .content_type = if (mode == .merge_patch) "application/merge-patch+json" else "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, self.table_mutation_budget);
        defer resp.deinit(self.alloc);
        const disposition = try uniqueMutationOutcome(resp);
        if (resp.status == 409 and
            std.mem.eql(u8, disposition orelse "", routes.Routes.raft_mutation_outcome_not_proposed) and
            responseHasHeaderValueAnyStatus(resp, routes.Routes.table_mutation_error_header, routes.Routes.table_mutation_error_fk_publication))
            return error.ForeignKeyGenerationPublicationRequired;
        mapResponseStatus(resp, error.InvalidSchemaUpdateRequest, error.TableNotFound, error.SchemaVersionChanged) catch |err| switch (err) {
            error.UnexpectedHttpStatus => return error.MetadataMutationOutcomeUnknown,
            else => return err,
        };
        const WireResult = struct { version: u32, schema_json: []const u8 };
        // The mutation may already be durable if its result cannot be decoded.
        var parsed = parseJson(WireResult, self.alloc, resp.body) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        return .{
            .version = parsed.value.version,
            .schema_json = self.alloc.dupe(u8, parsed.value.schema_json) catch return error.MetadataMutationOutcomeUnknown,
        };
    }

    /// Privacy admission and checkpoint staging belong to the metadata owner.
    /// A remote API issuer forwards one mutation, never stages local blobs.
    pub fn forwardPrivacyMutation(self: *MetadataHttpClient, base_uri: []const u8, table: []const u8, body: []const u8, if_match: ?[]const u8, scan: bool, request: @import("antfly_local_sources").api_operation.RequestContext) !@import("../api/privacy.zig").Response {
        try request.ensureActive();
        const encoded = try percentEncodePathComponent(self.alloc, table);
        defer self.alloc.free(encoded);
        const path = try std.fmt.allocPrint(self.alloc, "/internal/v1/tables/{s}/privacy{s}", .{ encoded, if (scan) "/scans" else "" });
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        const timeout = (try request.remainingTimeoutMs()) orelse @as(u32, @intCast(@import("antfly_public_limits").Execution.max_timeout_ms));
        var signal = http_common.RequestCancellation.fromToken(request.cancellation);
        var timeout_buffer: [20]u8 = undefined;
        const budget_header = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{@min(timeout, @import("antfly_public_limits").Execution.max_timeout_ms)});
        const headers = [_]http_common.RequestHeader{
            .{ .name = @import("antfly_public_limits").Execution.timeout_header, .value = budget_header },
            .{ .name = "If-Match", .value = if_match orelse "" },
        };
        var response = try self.executeWithRetryPolicy(.transport, .{ .method = if (scan) .POST else .PUT, .uri = uri, .body = body, .content_type = "application/json", .headers = if (if_match != null) &headers else headers[0..1], .timeout_ms = timeout, .cancellation = &signal }, if (request.deadline_ns) |deadline| .{ .deadline_ns = deadline, .cancellation = &signal } else null, .at_most_once);
        defer response.deinit(self.alloc);
        // Decode the scalar outcome before allocating any reply storage. All
        // subsequent response observations share the same ambiguity boundary.
        const disposition = try uniqueMutationOutcome(response);
        const outcome: ?@import("../api/public_table_http.zig").MetadataMutationOutcome = if (std.mem.eql(u8, disposition orelse "", routes.Routes.raft_mutation_outcome_unknown)) .unknown else null;
        return self.ownPrivacyMutationResponse(response, outcome) catch |err|
            return @import("../api/privacy.zig").mutationObservationError(response.status, outcome, err);
    }

    fn ownPrivacyMutationResponse(self: *MetadataHttpClient, response: http_common.HttpResponse, outcome: ?@import("../api/public_table_http.zig").MetadataMutationOutcome) !@import("../api/privacy.zig").Response {
        var result: @import("../api/privacy.zig").Response = .{ .response = .{ .status = response.status, .body = try self.alloc.dupe(u8, response.body), .json = true, .metadata_mutation_outcome = outcome } };
        errdefer result.deinit(self.alloc);
        result.etag = if (responseHeader(response, "ETag")) |etag| try self.alloc.dupe(u8, etag) else null;
        if (responseHeader(response, "Retry-After")) |value| {
            result.response.retry_after_seconds = std.fmt.parseUnsigned(u32, std.mem.trim(u8, value, " \t\r\n"), 10) catch null;
        }
        return result;
    }

    pub fn replaceTableDefinition(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !void {
        return self.replaceTableDefinitionWithBudget(base_uri, table_name, body, null);
    }

    pub fn replaceTableDefinitionWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
        budget: ?RequestBudget,
    ) !void {
        var resp = try self.requestTableDefinitionReplacement(base_uri, table_name, routes.Routes.internal_table_definition_suffix, body, budget);
        defer resp.deinit(self.alloc);
        mapResponseStatus(
            resp,
            error.InvalidTableDefinitionReplacement,
            error.TableNotFound,
            error.TableGenerationChanged,
        ) catch |err| switch (err) {
            error.UnexpectedHttpStatus => return error.MetadataMutationOutcomeUnknown,
            else => return err,
        };
    }

    pub fn replaceTableDefinitionStamped(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !?metadata_api.CatalogMutationStamp {
        if (try self.tryReplaceTableDefinitionStamped(base_uri, table_name, body)) |stamp|
            return stamp;
        try self.replaceTableDefinition(base_uri, table_name, body);
        return null;
    }

    /// Attempt only the receipt-capable route. A null result proves the peer
    /// lacks the capability and, critically, that no legacy mutation was
    /// admitted. Proxies use this form so they can advertise 405 safely.
    pub fn tryReplaceTableDefinitionStamped(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !?metadata_api.CatalogMutationStamp {
        return self.tryReplaceTableDefinitionStampedWithBudget(base_uri, table_name, body, null);
    }

    pub fn tryReplaceTableDefinitionStampedWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
        budget: ?RequestBudget,
    ) !?metadata_api.CatalogMutationStamp {
        var resp = try self.requestTableDefinitionReplacement(base_uri, table_name, routes.Routes.internal_table_definition_stamped_suffix, body, budget);
        defer resp.deinit(self.alloc);
        if (resp.status == 404 or resp.status == 405) {
            // Capability handlers reject before mutation admission. The
            // caller decides whether it owns a safe legacy fallback.
            return null;
        }
        mapResponseStatus(
            resp,
            error.InvalidTableDefinitionReplacement,
            error.TableNotFound,
            error.TableGenerationChanged,
        ) catch |err| switch (err) {
            error.UnexpectedHttpStatus => return error.MetadataMutationOutcomeUnknown,
            else => return err,
        };
        var parsed = parseJson(metadata_api.CatalogMutationStamp, self.alloc, resp.body) catch
            // A successful status means the compare-and-swap may already be
            // committed. A malformed receipt cannot be retried safely.
            return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        return parsed.value;
    }

    fn requestTableDefinitionReplacement(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, suffix: []const u8, body: []const u8, caller_budget: ?RequestBudget) !http_common.HttpResponse {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            suffix,
        });
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        const default_clock: RequestBudget = .{ .deadline_ns = 0 };
        const budget = caller_budget orelse RequestBudget{
            .deadline_ns = default_clock.nowNs() +| @as(u64, default_request_timeout_ms) * std.time.ns_per_ms,
        };
        var response = try self.executeWithRetryPolicy(.transport, .{
            .method = .PUT,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, budget, .pinned_table_definition);
        if (mutationWasNotApplied(response)) {
            response.deinit(self.alloc);
            return error.MetadataMutationNotApplied;
        }
        return response;
    }

    pub fn restoreTable(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
    ) !void {
        return self.restoreTableWithBudget(base_uri, table_name, body, self.table_mutation_budget);
    }

    pub fn restoreTableWithBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        body: []const u8,
        budget: ?RequestBudget,
    ) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            routes.Routes.internal_table_restore_suffix,
        });
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        // Sample the borrowed clock once for both the owner deadline and
        // transport ceiling. The routing driver owns all pre-admission retries.
        var request = try applyRequestBudget(.{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        var buffer: [16]u8 = undefined;
        var headers: [1]http_common.RequestHeader = undefined;
        if (budget != null) {
            const limits = @import("antfly_public_limits").Execution;
            const owner_ms = @min(lifecycleOwnerBudget(request.timeout_ms.?), limits.max_timeout_ms);
            headers[0] = .{ .name = limits.timeout_header, .value = try std.fmt.bufPrint(&buffer, "{d}", .{owner_ms}) };
            request.headers = &headers;
        }
        var resp = try self.executeTableMutationOnce(request, null);
        defer resp.deinit(self.alloc);
        if (resp.status == 409) {
            if (responseHeader(resp, routes.Routes.table_mutation_error_header)) |value| {
                if (std.mem.eql(u8, value, routes.Routes.table_restore_error_transition_active))
                    return error.TableTransitionActive;
                if (std.mem.eql(u8, value, routes.Routes.table_restore_error_already_exists))
                    return error.TableAlreadyExists;
            }
            return error.MetadataMutationOutcomeUnknown;
        }
        mapResponseStatus(resp, error.InvalidBackupRequest, null, null) catch |err| switch (err) {
            error.UnexpectedHttpStatus => return error.MetadataMutationOutcomeUnknown,
            else => return err,
        };
    }

    pub fn createIndex(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        index_name: []const u8,
        index_json: []const u8,
    ) !void {
        return self.createIndexWithBudget(base_uri, table_name, index_name, index_json, null);
    }

    pub fn createIndexWithBudget(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, index_name: []const u8, index_json: []const u8, budget: ?RequestBudget) !void {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            routes.Routes.internal_table_indexes_infix,
            index_name,
        });
        defer self.alloc.free(path);
        try self.requestIndexMutation(base_uri, path, .PUT, index_json, error.TableNotFound, budget);
    }

    pub fn dropIndex(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        index_name: []const u8,
    ) !void {
        return self.dropIndexWithBudget(base_uri, table_name, index_name, null);
    }

    pub fn dropIndexWithBudget(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, index_name: []const u8, budget: ?RequestBudget) !void {
        _ = try self.dropIndexStampedWithBudget(base_uri, table_name, index_name, budget);
    }

    pub fn dropIndexStampedWithBudget(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, index_name: []const u8, budget: ?RequestBudget) !?metadata_api.CatalogMutationStamp {
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            table_name,
            routes.Routes.internal_table_indexes_infix,
            index_name,
        });
        defer self.alloc.free(path);
        var scoped = self.*;
        scoped.table_mutation_budget = budget;
        var response = try scoped.executeLifecycleMutation(base_uri, .DELETE, path, null, null, error.IndexNotFound, error.TableTransitionActive);
        defer response.deinit(self.alloc);
        // A legacy metadata server can commit the drop without a stamp.
        // Reconcile in that case. Never send a second DELETE to get a stamp.
        const encoded = response.header(routes.Routes.catalog_mutation_stamp_header) orelse return null;
        var parsed = parseJson(metadata_api.CatalogMutationStamp, self.alloc, encoded) catch return error.MetadataMutationOutcomeUnknown;
        defer parsed.deinit();
        const stamp = parsed.value;
        if (stamp.metadata_group_id == 0 or stamp.index == 0 or stamp.term == 0 or std.mem.allEqual(u8, &stamp.metadata_incarnation, 0))
            return error.MetadataMutationOutcomeUnknown;
        return stamp;
    }

    /// The routing layer owns failover. Only a proven unsent request or
    /// explicit non-admission / non-application permits another delivery.
    fn executeTableMutationOnce(self: *MetadataHttpClient, req: http_common.HttpRequest, budget: ?RequestBudget) !http_common.HttpResponse {
        var delivery: http_common.RequestDeliveryTracker = .{};
        var request = try applyRequestBudget(req, budget);
        request.delivery_tracker = &delivery;
        var response = internal_service_auth.executeRequest(self.alloc, self.executor, request, self.internal_service) catch |err| {
            const state = delivery.load();
            if (write_outcome.transportFailure(state, err).mayResubmit())
                return error.RaftMutationRequestNotSent;
            return error.MetadataMutationOutcomeUnknown;
        };
        errdefer response.deinit(self.alloc);
        // As on the forwarded path, a protocol error is definitive only
        // with a single proof that this mutation never entered consensus.
        if (response.status == 426) {
            const proof = (try uniqueMutationOutcome(response)) orelse return error.MetadataMutationOutcomeUnknown;
            if (!std.mem.eql(u8, proof, routes.Routes.raft_mutation_outcome_not_proposed))
                return error.MetadataMutationOutcomeUnknown;
            return error.TableTopologyProtocolUpgradeRequired;
        }
        if (isMetadataMutationNotAdmittedResponse(response)) return error.NotLeader;
        if (mutationWasNotApplied(response)) return error.MetadataMutationNotApplied;
        return response;
    }

    fn requestIndexMutation(self: *MetadataHttpClient, base_uri: []const u8, path: []const u8, method: http_common.Method, body: ?[]const u8, not_found: anyerror, budget: ?RequestBudget) !void {
        var scoped = self.*;
        scoped.table_mutation_budget = budget;
        try scoped.requestLifecycleMutation(void, base_uri, method, path, body, if (body != null) error.InvalidCreateIndexRequest else null, not_found, error.TableTransitionActive);
    }

    fn requestLifecycleMutation(
        self: *MetadataHttpClient,
        comptime T: type,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: ?[]const u8,
        bad_request: ?anyerror,
        not_found_err: ?anyerror,
        conflict: ?anyerror,
    ) !(if (T == void) void else std.json.Parsed(T)) {
        var response = try self.executeLifecycleMutation(base_uri, method, path, body, bad_request, not_found_err, conflict);
        defer response.deinit(self.alloc);
        if (T != void) return parseJson(T, self.alloc, response.body) catch return error.MetadataMutationOutcomeUnknown;
    }

    fn executeLifecycleMutation(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: ?[]const u8,
        bad_request: ?anyerror,
        not_found_err: ?anyerror,
        conflict: ?anyerror,
    ) !http_common.HttpResponse {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        var response = try self.executeTableMutationOnce(.{
            .method = method,
            .uri = uri,
            .body = body orelse "",
            .content_type = if (body != null) "application/json" else null,
            .timeout_ms = default_request_timeout_ms,
        }, self.table_mutation_budget);
        errdefer response.deinit(self.alloc);
        mapResponseStatus(response, bad_request, not_found_err, conflict) catch |err| switch (err) {
            error.UnexpectedHttpStatus => return error.MetadataMutationOutcomeUnknown,
            else => return err,
        };
        return response;
    }

    pub fn putArtifactEnrichment(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        enrichment_name: []const u8,
        enrichment_json: []const u8,
    ) !void {
        const escaped_table_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(escaped_table_name);
        const escaped_enrichment_name = try percentEncodePathComponent(self.alloc, enrichment_name);
        defer self.alloc.free(escaped_enrichment_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            escaped_table_name,
            routes.Routes.internal_table_enrichments_infix,
            escaped_enrichment_name,
        });
        defer self.alloc.free(path);
        try self.requestLifecycleMutation(void, base_uri, .PUT, path, enrichment_json, error.InvalidExtensionEnrichment, error.TableNotFound, error.TableTransitionActive);
    }

    pub fn deleteArtifactEnrichment(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        table_name: []const u8,
        enrichment_name: []const u8,
    ) !void {
        const escaped_table_name = try percentEncodePathComponent(self.alloc, table_name);
        defer self.alloc.free(escaped_table_name);
        const escaped_enrichment_name = try percentEncodePathComponent(self.alloc, enrichment_name);
        defer self.alloc.free(escaped_enrichment_name);
        const path = try std.fmt.allocPrint(self.alloc, "{s}{s}{s}{s}", .{
            routes.Routes.internal_tables_prefix,
            escaped_table_name,
            routes.Routes.internal_table_enrichments_infix,
            escaped_enrichment_name,
        });
        defer self.alloc.free(path);
        try self.requestLifecycleMutation(void, base_uri, .DELETE, path, null, error.InvalidExtensionEnrichment, error.EnrichmentNotFound, error.TableTransitionActive);
    }

    pub fn requestTableSplit(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, body: []const u8) !void {
        try self.requestRangeTransition(base_uri, table_name, routes.Routes.internal_split_suffix, body);
    }

    pub fn requestTableMerge(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, body: []const u8) !void {
        try self.requestRangeTransition(base_uri, table_name, routes.Routes.internal_merge_suffix, body);
    }

    fn requestRangeTransition(self: *MetadataHttpClient, base_uri: []const u8, table_name: []const u8, suffix: []const u8, body: []const u8) !void {
        const path = try std.mem.concat(self.alloc, u8, &.{ routes.Routes.internal_tables_prefix, table_name, suffix });
        defer self.alloc.free(path);
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);
        // A broad leader hint can follow a committed nomination. Only
        // repeat a POST if it provably never reached proposal admission.
        var response = try self.executeWithRetryPolicy(.transport, .{
            .method = .POST,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, null, .at_most_once);
        defer response.deinit(self.alloc);
        _ = try uniqueMutationOutcome(response);
        if (mutationWasNotApplied(response)) return error.MetadataMutationNotApplied;
        if (response.status >= 500) return error.MetadataMutationOutcomeUnknown;
        try mapResponseStatus(response, null, null, error.DocIdentityNamespaceMismatch);
    }

    fn getJson(self: *MetadataHttpClient, comptime T: type, base_uri: []const u8, path: []const u8) !std.json.Parsed(T) {
        return try self.getJsonWithBudget(T, base_uri, path, null);
    }

    fn getJsonWithBudget(
        self: *MetadataHttpClient,
        comptime T: type,
        base_uri: []const u8,
        path: []const u8,
        budget: ?RequestBudget,
    ) !std.json.Parsed(T) {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetryBudget(.{
            .method = .GET,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        defer resp.deinit(self.alloc);
        if (T == metadata_api.AdminSnapshot) try requireSnapshotAccess(resp.status);
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        var parsed = try parseJson(T, self.alloc, resp.body);
        errdefer parsed.deinit();
        try ensureRequestBudget(budget);
        return parsed;
    }

    fn getJsonValue(self: *MetadataHttpClient, comptime T: type, base_uri: []const u8, path: []const u8) !T {
        return try self.getJsonValueWithBudget(T, base_uri, path, null);
    }

    fn getJsonValueWithBudget(
        self: *MetadataHttpClient,
        comptime T: type,
        base_uri: []const u8,
        path: []const u8,
        budget: ?RequestBudget,
    ) !T {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetryBudget(.{
            .method = .GET,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        defer resp.deinit(self.alloc);
        if (T == metadata_api.MetadataHead) try requireSnapshotAccess(resp.status);
        if (resp.status < 200 or resp.status >= 300) return error.UnexpectedHttpStatus;
        const parsed = try record_json.parseFromSlice(T, self.alloc, resp.body, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        try ensureRequestBudget(budget);
        // Value-returning endpoints must not borrow response or parser memory.
        // Status has one string field; canonicalize it before either owner is
        // released, including parser-owned storage for escaped JSON strings.
        if (T == metadata_api.TableTopologyProtocolStatus) {
            var status = parsed.value;
            // Only the response header can supply the peer's vote.
            status.statement_decoder = metadata_api.observedStatementDecoder(resp.headers);
            return status;
        }
        if (T == metadata_api.MetadataStatus)
            return metadata_api.stabilizeMetadataStatus(parsed.value);
        if (T == metadata_api.MetadataRuntimeTopology)
            return metadata_api.stabilizeMetadataRuntimeTopology(parsed.value);
        return parsed.value;
    }

    fn requestWithBody(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: []const u8,
        bad_request_err: ?anyerror,
        not_found_err: ?anyerror,
        conflict_err: ?anyerror,
    ) !void {
        return self.requestWithBodyBudget(base_uri, method, path, body, bad_request_err, not_found_err, conflict_err, null);
    }

    fn requestWithBodyBudget(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: []const u8,
        bad_request_err: ?anyerror,
        not_found_err: ?anyerror,
        conflict_err: ?anyerror,
        budget: ?RequestBudget,
    ) !void {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetryBudget(.{
            .method = method,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        }, budget);
        defer resp.deinit(self.alloc);
        try mapResponseStatus(resp, bad_request_err, not_found_err, conflict_err);
    }

    fn requestJsonWithBody(
        self: *MetadataHttpClient,
        comptime T: type,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        body: []const u8,
        bad_request_err: ?anyerror,
        not_found_err: ?anyerror,
        conflict_err: ?anyerror,
    ) !std.json.Parsed(T) {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetry(.{
            .method = method,
            .uri = uri,
            .body = body,
            .content_type = "application/json",
            .timeout_ms = default_request_timeout_ms,
        });
        defer resp.deinit(self.alloc);
        try mapResponseStatus(resp, bad_request_err, not_found_err, conflict_err);
        return try parseJson(T, self.alloc, resp.body);
    }

    fn requestNoBody(
        self: *MetadataHttpClient,
        base_uri: []const u8,
        method: http_common.Method,
        path: []const u8,
        not_found_err: ?anyerror,
        bad_request_err: ?anyerror,
        conflict_err: ?anyerror,
    ) !void {
        const uri = try join(self.alloc, base_uri, path);
        defer self.alloc.free(uri);

        var resp = try self.executeWithRetry(.{
            .method = method,
            .uri = uri,
            .timeout_ms = default_request_timeout_ms,
        });
        defer resp.deinit(self.alloc);
        try mapResponseStatus(resp, bad_request_err, not_found_err, conflict_err);
    }

    fn executeWithRetry(self: *MetadataHttpClient, req: http_common.HttpRequest) !http_common.HttpResponse {
        return try self.executeWithRetryBudget(req, null);
    }

    fn executeWithRetryBudget(
        self: *MetadataHttpClient,
        req: http_common.HttpRequest,
        budget: ?RequestBudget,
    ) !http_common.HttpResponse {
        return try self.executeWithRetryPolicy(.transport, req, budget, .replay_safe);
    }

    fn executeWithRetryPolicy(
        self: *MetadataHttpClient,
        timeout_scope: enum { transport, routing },
        req: http_common.HttpRequest,
        budget: ?RequestBudget,
        retry_policy: RetryPolicy,
    ) !http_common.HttpResponse {
        var transport_attempt: usize = 0;
        var not_leader_attempt: usize = 0;
        var previous_not_applied = false;
        var local_delivery: http_common.RequestDeliveryTracker = .{};
        const delivery = req.delivery_tracker orelse &local_delivery;
        while (true) {
            var controlled_req = applyRequestBudget(req, budget) catch |err|
                return if (previous_not_applied) error.MetadataMutationNotApplied else err;
            // Encode the remaining portion of the caller's deadline on every
            // attempt, before authentication. A retry must never grant the
            // server time already consumed by an earlier exchange.
            var encoded: [10]u8 = undefined;
            var routing_header: [1]http_common.RequestHeader = undefined;
            if (timeout_scope == .routing and budget != null) {
                if (req.headers.len != 0) return error.InvalidRoutingHeaders;
                routing_header[0] = .{
                    .name = routes.routing_remaining_ms_header,
                    .value = std.fmt.bufPrint(&encoded, "{d}", .{controlled_req.timeout_ms.?}) catch unreachable,
                };
                controlled_req.headers = &routing_header;
            }
            if (retry_policy != .replay_safe) controlled_req.delivery_tracker = delivery;
            var resp = internal_service_auth.executeRequest(
                self.alloc,
                self.executor,
                controlled_req,
                self.internal_service,
            ) catch |err| {
                // Cancellation, response decoding and allocation can also
                // fail after transmission. Classify delivery before deciding
                // whether this particular transport error is retryable.
                if (retry_policy != .replay_safe and !write_outcome.transportFailure(delivery.load(), err).mayResubmit())
                    return error.MetadataMutationOutcomeUnknown;
                switch (err) {
                    error.ConnectionRefused,
                    error.HttpConnectionClosing,
                    error.ConnectionResetByPeer,
                    error.BrokenPipe,
                    error.EndOfStream,
                    error.Timeout,
                    => {},
                    // A pooled connection can close while a topology reply
                    // is in flight. Only repeat a read, with the same budget.
                    error.UpstreamResponseTruncated => if (retry_policy != .replay_safe or req.method != .GET) return err,
                    error.ConnectionTimedOut => if (retry_policy == .replay_safe) return err,
                    else => return err,
                }
                if (transport_attempt >= max_transport_retries) return err;
                transport_attempt += 1;
                continue;
            };
            const not_applied = retry_policy == .pinned_table_definition and mutationWasNotApplied(resp);
            const retryable_authority_response = switch (retry_policy) {
                .replay_safe => resp.status != 401 and resp.status != 403 and isMetadataNotLeaderResponse(resp),
                .at_most_once, .pinned_table_definition => isMetadataMutationNotAdmittedResponse(resp),
            };
            if (!retryable_authority_response and !not_applied) return resp;
            if (not_leader_attempt >= max_metadata_not_leader_retries) {
                if (not_applied) return resp;
                resp.deinit(self.alloc);
                return error.NotLeader;
            }
            const retry_delay_ns = if (retry_policy != .replay_safe)
                metadataAuthorityRetryDelayNs(resp)
            else
                0;
            if (not_applied) {
                if (budget) |value| {
                    if (retry_delay_ns >= value.deadline_ns -| value.nowNs()) return resp;
                }
                if (controlled_req.cancellation) |signal| {
                    if (signal.isCancelled()) return resp;
                }
            }
            previous_not_applied = not_applied;
            not_leader_attempt += 1;
            resp.deinit(self.alloc);
            if (retry_delay_ns != 0) {
                waitBeforeMetadataMutationRetry(retry_delay_ns, budget, controlled_req.cancellation) catch |err|
                    return if (not_applied) error.MetadataMutationNotApplied else err;
            }
        }
    }

    fn isMetadataNotLeaderResponse(resp: http_common.HttpResponse) bool {
        return responseHasHeaderValue(
            resp,
            http_common.metadata_not_leader_header,
            http_common.metadata_not_leader_value,
        );
    }

    fn isMetadataMutationNotAdmittedResponse(resp: http_common.HttpResponse) bool {
        if (resp.status != 503) return false;
        // A legacy peer can supply just the non-admission proof. A newer
        // peer's outcome must agree with it, with no conflicting duplicates.
        if (uniqueMutationOutcome(resp) catch return false) |outcome|
            if (!std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed)) return false;
        const proof = (resp.singleHeader(http_common.metadata_mutation_not_admitted_header) catch return false) orelse return false;
        return std.ascii.eqlIgnoreCase(proof, http_common.metadata_mutation_not_admitted_value);
    }

    const dispatch_rejection = "{\"error\":\"REQUEST_DISPATCH_UNAVAILABLE\",\"message\":\"request was not dispatched\"}";

    fn uniqueMutationOutcome(resp: http_common.HttpResponse) !?[]const u8 {
        return resp.singleHeader(routes.Routes.raft_mutation_outcome_header) catch return error.MetadataMutationOutcomeUnknown;
    }

    fn catalogMutationOutcome(resp: http_common.HttpResponse, possible_submission: *bool) ![]const u8 {
        if (try uniqueMutationOutcome(resp)) |outcome| return outcome;
        // Only a headerless, exact httpx refusal proves the handler was
        // never dispatched. A conflicting or unknown outcome takes priority.
        if (resp.status == 503 and std.mem.eql(u8, resp.body, dispatch_rejection)) {
            possible_submission.* = false;
            return error.RaftMutationRequestNotSent;
        }
        if (resp.status == 404 or resp.status == 405 or resp.status == 426) return error.TableTopologyProtocolUpgradeRequired;
        return error.MetadataMutationOutcomeUnknown;
    }

    fn mutationWasNotApplied(resp: http_common.HttpResponse) bool {
        if (resp.status != 503) return false;
        const outcome = uniqueMutationOutcome(resp) catch return false;
        return std.mem.eql(u8, outcome orelse return false, routes.Routes.raft_mutation_outcome_not_applied);
    }

    fn responseHasHeaderValue(resp: http_common.HttpResponse, name: []const u8, value: []const u8) bool {
        if (resp.status != 503) return false;
        return responseHasHeaderValueAnyStatus(resp, name, value);
    }

    fn sqlSnapshotVersion(resp: http_common.HttpResponse) u8 {
        var version: u8 = 0;
        for (resp.headers) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, sql_snapshot_header)) continue;
            const value = std.mem.trim(u8, header.value, " \t");
            if (version != 0 or value.len != 1 or (value[0] != '1' and value[0] != '2')) return 0;
            version = value[0] - '0';
        }
        return version;
    }

    fn responseHeader(resp: http_common.HttpResponse, name: []const u8) ?[]const u8 {
        // Real executors lift standard media into its dedicated response
        // field; custom executors may retain it in headers instead. Authority
        // reads must validate either representation, never reject live work
        // because the test double used a different transport layout.
        if (std.ascii.eqlIgnoreCase(name, "content-type")) if (resp.content_type) |value| return std.mem.trim(u8, value, " \t\r\n");
        for (resp.headers) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, name))
                return std.mem.trim(u8, header.value, " \t\r\n");
        }
        return null;
    }

    fn responseHasHeaderValueAnyStatus(resp: http_common.HttpResponse, name: []const u8, value: []const u8) bool {
        for (resp.headers) |header| {
            if (std.ascii.eqlIgnoreCase(header.name, name) and
                std.ascii.eqlIgnoreCase(std.mem.trim(u8, header.value, " \t\r\n"), value))
            {
                return true;
            }
        }
        return false;
    }

    fn metadataAuthorityRetryDelayNs(resp: http_common.HttpResponse) u64 {
        for (resp.headers) |header| {
            if (!std.ascii.eqlIgnoreCase(header.name, "Retry-After")) continue;
            const seconds = std.fmt.parseUnsigned(
                u64,
                std.mem.trim(u8, header.value, " \t\r\n"),
                10,
            ) catch break;
            return @min(
                seconds *| std.time.ns_per_s,
                max_mutation_authority_retry_delay_ns,
            );
        }
        return default_mutation_authority_retry_delay_ns;
    }

    fn waitBeforeMetadataMutationRetry(
        requested_delay_ns: u64,
        budget: ?RequestBudget,
        cancellation: ?*const http_common.RequestCancellation,
    ) !void {
        const started_ns = if (budget) |value| value.nowNs() else platform_time.monotonicNs();
        var delay_ns = requested_delay_ns;
        if (budget) |value| {
            if (started_ns >= value.deadline_ns) return error.Timeout;
            delay_ns = @min(delay_ns, value.deadline_ns - started_ns);
        }

        var remaining_ns = delay_ns;
        while (remaining_ns != 0) {
            if (cancellation) |signal| {
                if (signal.isCancelled()) return error.Cancelled;
            }
            const slice_ns = @min(remaining_ns, mutation_authority_retry_cancellation_slice_ns);
            if (budget) |value|
                try value.sleepNs(slice_ns)
            else
                platform_time.sleepNs(slice_ns);
            remaining_ns -= slice_ns;
        }
    }

    fn mapStatus(status: u16, bad_request_err: ?anyerror, not_found_err: ?anyerror, conflict_err: ?anyerror) !void {
        if (status >= 200 and status < 300) return;
        if (status == 400) return bad_request_err orelse error.UnexpectedHttpStatus;
        if (status == 404) return not_found_err orelse error.UnexpectedHttpStatus;
        if (status == 409) return conflict_err orelse error.UnexpectedHttpStatus;
        if (status == 405) return error.UnsupportedOperation;
        return error.UnexpectedHttpStatus;
    }

    fn mapResponseStatus(resp: http_common.HttpResponse, bad_request_err: ?anyerror, not_found_err: ?anyerror, conflict_err: ?anyerror) !void {
        if (resp.status == 409) {
            // Domain rejections are definite, not optimistic CAS races. In
            // particular a privacy caller must not retry the same alias fence
            // eight times and erase the actionable identity on its public API.
            inline for (routes.definition_conflicts) |err| {
                if (std.mem.eql(u8, resp.body, @errorName(err))) return err;
            }
            for (resp.headers) |header| {
                if (std.ascii.eqlIgnoreCase(header.name, routes.Routes.table_mutation_error_header) and
                    std.mem.eql(u8, header.value, routes.Routes.table_mutation_error_artifact_dependency))
                {
                    return error.InvalidEnrichmentConfig;
                }
            }
            for (resp.headers) |header| {
                if (std.ascii.eqlIgnoreCase(header.name, routes.Routes.extension_lifecycle_error_header) and
                    std.mem.eql(u8, header.value, routes.Routes.extension_lifecycle_error_conflict))
                {
                    return error.ExtensionLifecycleConflict;
                }
            }
        }
        return mapStatus(resp.status, bad_request_err, not_found_err, conflict_err);
    }
};

fn applyRequestBudget(req: http_common.HttpRequest, budget: ?RequestBudget) !http_common.HttpRequest {
    const value = budget orelse return req;
    const cancellation = value.cancellation orelse req.cancellation;
    if (cancellation) |signal| try checkRequestCancellation(signal);
    const now_ns = value.nowNs();
    if (now_ns >= value.deadline_ns) return error.Timeout;
    const remaining_ns = value.deadline_ns - now_ns;
    const remaining_ms = (remaining_ns +| (std.time.ns_per_ms - 1)) / std.time.ns_per_ms;
    const bounded_ms: u32 = @intCast(@min(remaining_ms, std.math.maxInt(u32)));
    var controlled = req;
    controlled.timeout_ms = if (req.timeout_ms) |request_timeout_ms|
        @min(request_timeout_ms, bounded_ms)
    else
        bounded_ms;
    controlled.cancellation = cancellation;
    return controlled;
}

fn join(alloc: std.mem.Allocator, base_uri: []const u8, path: []const u8) ![]u8 {
    return try raft_routes.Routes.join(alloc, base_uri, path);
}

fn parseJson(comptime T: type, alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(T) {
    return try record_json.parseFromSlice(T, alloc, bytes, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
}

fn nodeStatusRouteForBody(alloc: std.mem.Allocator, body: []const u8) ![]u8 {
    const Parsed = struct {
        store_id: u64,
    };
    const parsed = try record_reader.parseFromSlice(Parsed, alloc, body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
    defer parsed.deinit();
    return try std.fmt.allocPrint(alloc, "{s}{d}{s}", .{
        routes.Routes.internal_nodes_prefix,
        parsed.value.store_id,
        routes.Routes.internal_node_status_suffix,
    });
}

pub const consumer_tests = consumerTests();
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const test_owner_root = @import("antfly_source_root");
    if (@hasDecl(test_owner_root, "implementation_tests_only") and test_owner_root.implementation_tests_only) return struct {};
    const Suite = struct {
        test "metadata routing clients preserve the borrowed clock in every relative deadline" {
            var sim = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 17 * std.time.ns_per_s });
            defer sim.deinit();
            const Executor = struct {
                calls: usize = 0,
                expected_ms: []const u8 = "1501",
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings(self.expected_ms, req.header(routes.routing_remaining_ms_header).?);
                    self.calls += 1;
                    return .{
                        .status = 504,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "deadline exceeded"),
                    };
                }
            };
            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            const budget = RequestBudget{ .io = sim.io(), .deadline_ns = 18 * std.time.ns_per_s + 501 * std.time.ns_per_ms };
            const uri = "http://metadata.test";
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.fetchRoutingSnapshotWithBudget(uri, budget));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.fetchLinearizableRoutingSnapshot(uri, budget));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.waitForRoutingChange(uri, .{}, false, budget));
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.awaitCatalogRoute(uri, .{ .query = .{ .table_name = "docs", .selector = .table } }, budget));
            sim.monotonic_ns += 500 * std.time.ns_per_ms;
            executor.expected_ms = "1001";
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.fetchRoutingSnapshotWithBudget(uri, budget));
            try std.testing.expectEqual(@as(usize, 5), executor.calls);
            sim.monotonic_ns = budget.deadline_ns;
            try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, client.fetchRoutingSnapshotWithBudget(uri, budget));
            try std.testing.expectEqual(@as(usize, 5), executor.calls);
        }

        test "metadata routing client forwards relative deadline and preserves timeout" {
            const TimeoutExecutor = struct {
                saw_budget: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.routing_snapshot));
                    const raw = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
                    const remaining_ms = try std.fmt.parseUnsigned(u64, raw, 10);
                    try std.testing.expect(remaining_ms > 0);
                    try std.testing.expect(remaining_ms <= 1_000);
                    self.saw_budget = true;
                    return .{
                        .status = 504,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "request deadline exceeded"),
                    };
                }
            };

            var executor = TimeoutExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.CatalogRoutingSnapshotTimeout,
                client.fetchRoutingSnapshotWithBudget("http://127.0.0.1:9000", .{
                    .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                }),
            );
            try std.testing.expect(executor.saw_budget);
        }

        test "budgeted admin snapshots reject cancellation after transport completion" {
            const Executor = struct {
                cancellation: *http_common.RequestCancellation,
                expected_method: http_common.Method,
                expected_path: []const u8,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(self.expected_method, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, self.expected_path));
                    // Simulate cancellation racing a successful response. The client
                    // must reject the parsed value instead of returning work that
                    // completed outside the caller's request lifetime.
                    self.cancellation.cancel();
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"status":{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":3,"metrics":{}},"tables":[],"ranges":[],"stores":[],"placement_intents":[],"split_transitions":[],"merge_transitions":[]}
                        ),
                    };
                }
            };

            var eventual_cancellation: http_common.RequestCancellation = .{};
            var eventual_executor = Executor{
                .cancellation = &eventual_cancellation,
                .expected_method = .GET,
                .expected_path = routes.Routes.admin_snapshot,
            };
            var eventual_client = MetadataHttpClient.init(std.testing.allocator, eventual_executor.executor());
            try std.testing.expectError(
                error.Cancelled,
                eventual_client.fetchSnapshotWithBudget("http://127.0.0.1:9000", .{
                    .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                    .cancellation = &eventual_cancellation,
                }),
            );

            var linearizable_cancellation: http_common.RequestCancellation = .{};
            var linearizable_executor = Executor{
                .cancellation = &linearizable_cancellation,
                .expected_method = .POST,
                .expected_path = routes.Routes.internal_linearizable_snapshot,
            };
            var linearizable_client = MetadataHttpClient.init(std.testing.allocator, linearizable_executor.executor());
            try std.testing.expectError(
                error.Cancelled,
                linearizable_client.fetchLinearizableSnapshot("http://127.0.0.1:9000", .{
                    .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                    .cancellation = &linearizable_cancellation,
                }),
            );
        }

        test "budgeted metadata values reject cancellation after transport completion" {
            const Executor = struct {
                cancellation: *http_common.RequestCancellation,
                expected_path: []const u8,
                response_body: []const u8,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, self.expected_path));
                    self.cancellation.cancel();
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, self.response_body),
                    };
                }
            };

            var head_cancellation: http_common.RequestCancellation = .{};
            var head_executor = Executor{
                .cancellation = &head_cancellation,
                .expected_path = routes.Routes.head,
                .response_body =
                \\{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":4}
                ,
            };
            var head_client = MetadataHttpClient.init(std.testing.allocator, head_executor.executor());
            try std.testing.expectError(
                error.Cancelled,
                head_client.fetchHeadWithBudget("http://127.0.0.1:9000", .{
                    .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                    .cancellation = &head_cancellation,
                }),
            );

            var capabilities_cancellation: http_common.RequestCancellation = .{};
            var capabilities_executor = Executor{
                .cancellation = &capabilities_cancellation,
                .expected_path = routes.Routes.capabilities,
                .response_body =
                \\{"catalog_routing_protocol_min":2,"catalog_routing_protocol_max":2}
                ,
            };
            var capabilities_client = MetadataHttpClient.init(std.testing.allocator, capabilities_executor.executor());
            try std.testing.expectError(
                error.Cancelled,
                capabilities_client.fetchCapabilities("http://127.0.0.1:9000", .{
                    .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                    .cancellation = &capabilities_cancellation,
                }),
            );
        }

        test "metadata capability client distinguishes advertised routing from N-1 absence" {
            const Executor = struct {
                status: u16,
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.capabilities));
                    return .{
                        .status = self.status,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, if (self.status == 200)
                            "{\"catalog_routing_protocol_min\":2,\"catalog_routing_protocol_max\":2}"
                        else
                            "not found"),
                    };
                }
            };

            var current_executor = Executor{ .status = 200 };
            var current_client = MetadataHttpClient.init(std.testing.allocator, current_executor.executor());
            const capabilities = try current_client.fetchCapabilities("http://127.0.0.1:9000", null);
            try std.testing.expect(capabilities.supportsCatalogRouting(metadata_api.catalog_routing_protocol_current));

            var legacy_executor = Executor{ .status = 404 };
            var legacy_client = MetadataHttpClient.init(std.testing.allocator, legacy_executor.executor());
            try std.testing.expectError(
                error.UnsupportedOperation,
                legacy_client.fetchCapabilities("http://127.0.0.1:9000", null),
            );
        }

        test "metadata linearizable routing client uses compact internal endpoint" {
            const Executor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_linearizable_routing_snapshot));
                    try std.testing.expectEqualStrings("{}", req.body);
                    _ = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, "{\"metadata_group_id\":1,\"catalog_revision\":9,\"tables\":[],\"ranges\":[]}"),
                    };
                }
            };

            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            var result = try client.fetchLinearizableRoutingSnapshot("http://127.0.0.1:9000", .{
                .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
            });
            defer result.deinit();
            try std.testing.expectEqual(@as(u64, 9), result.value.catalog_revision);
        }

        test "metadata table routing client requests and preserves one full table definition" {
            const Executor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_table_routing_snapshot));
                    _ = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
                    const parsed = try std.json.parseFromSlice(metadata_api.CatalogTableRoutingSnapshotRequest, alloc, req.body, .{});
                    defer parsed.deinit();
                    try std.testing.expectEqualStrings("docs", parsed.value.table_name);
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, "{\"metadata_group_id\":1,\"catalog_revision\":9," ++
                            "\"tables\":[{\"table_id\":7,\"name\":\"docs\",\"schema_json\":\"{\\\"document\\\":{}}\",\"indexes_json\":\"{\\\"full_text_index_v0\\\":{}}\"}]," ++
                            "\"ranges\":[{\"range_id\":4,\"group_id\":71,\"table_id\":7,\"start_key\":\"\"}]}"),
                    };
                }
            };

            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            var result = try client.fetchTableRoutingSnapshot("http://127.0.0.1:9000", "docs", .{
                .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
            });
            defer result.deinit();
            try std.testing.expectEqual(@as(usize, 1), result.value.tables.len);
            try std.testing.expectEqualStrings("{\"document\":{}}", result.value.tables[0].schema_json);
            try std.testing.expectEqualStrings("{\"full_text_index_v0\":{}}", result.value.tables[0].indexes_json);
        }

        test "metadata routing change client forwards an authority-scoped long poll" {
            const Executor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_routing_authority));
                    _ = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
                    const parsed = try std.json.parseFromSlice(metadata_api.CatalogRoutingChangeRequest, alloc, req.body, .{});
                    defer parsed.deinit();
                    try std.testing.expectEqual(@as(u64, 7), parsed.value.observed_token.metadata_group_id);
                    try std.testing.expectEqual(@as(u64, 17), parsed.value.observed_token.revision);
                    try std.testing.expect(parsed.value.confirm_absence);
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, "{\"token\":{\"metadata_group_id\":7,\"revision\":18},\"disposition\":\"advanced\",\"changed\":true}"),
                    };
                }
            };

            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            var result = try client.waitForRoutingChange(
                "http://127.0.0.1:9000",
                .{ .metadata_group_id = 7, .revision = 17 },
                true,
                .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
            );
            defer result.deinit();
            try std.testing.expect(result.value.changed);
            try std.testing.expectEqual(metadata_api.CatalogRoutingChangeResult.Disposition.advanced, result.value.effectiveDisposition());
            try std.testing.expectEqual(@as(u64, 18), result.value.token.revision);
        }

        test "metadata route authority client bounds and strictly decodes statement grants and split deliveries" {
            const Executor = struct {
                body: []const u8 = "",
                limit: usize = 0,
                status: u16 = 200,
                pad: bool = false,

                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expectEqual(@as(?usize, self.limit), req.max_response_bytes);
                    // A custom executor can return valid JSON beyond the
                    // transport cap. Only the caller can reject that result.
                    const bytes = try alloc.alloc(u8, if (self.pad) self.limit + 1 else self.body.len);
                    @memcpy(bytes[0..self.body.len], self.body);
                    @memset(bytes[self.body.len..], ' ');
                    return .{ .status = self.status, .body = bytes };
                }
            };
            const a = std.testing.allocator;
            var executor: Executor = .{};
            var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            _ = client.withInternalServiceAuth("cluster-secret", "cluster-a");
            const uri = "http://metadata.invalid";
            const path = routes.Routes.internal_statement_preparation;
            const max = std.math.maxInt(u64);
            const pin = @import("storage/statement_activation.zig").StatementPin{ .classical = @splat(255), .pq_id = @splat(1) };
            inline for (.{
                routes.StatementSourceGrant{
                    .metadata_group = max,
                    .incarnation = @splat(1),
                    .record = @splat(1),
                    .generation = max,
                    .source = max,
                    .step = .{ .transition = max, .attempt = max, .destination = max - 1, .boundary = @splat(1), .kind = .acknowledge },
                    .activation = @splat(1),
                },
                routes.StatementBarrierGrant{ .metadata_group = max, .incarnation = @splat(255), .round = @splat(1), .receiver = max, .activation = @splat(1), .merge = false },
                routes.StatementSplitReply{ .receiver = max, .decision_base64 = "AA==", .parent_key = pin, .other_parent_key = pin },
                routes.StatementParentReply{ .receiver = max, .descriptor_base64 = "AA==", .donor = .{ .uri = "http://owner", .key = pin } },
            }) |reply| {
                const T = @TypeOf(reply);
                const budget: RequestBudget = .{ .deadline_ns = std.math.maxInt(u64) };
                const bytes = try record_json.valueAlloc(a, reply, .{});
                defer a.free(bytes);
                executor.limit = if (T == routes.StatementSplitReply or T == routes.StatementParentReply) routes.StatementSplitReply.wire_limit else 4096;
                try std.testing.expect(bytes.len < executor.limit);
                executor.body = bytes;
                const accepted = try client.fetchCatalogReadAt(T, uri, .POST, path, "{}", budget);
                defer accepted.deinit();
                try std.testing.expectEqualDeep(reply, accepted.value);

                // A partial response cannot certify a preparation, even
                // when its body happens to decode as a complete record.
                executor.status = 206;
                try std.testing.expectError(error.InvalidTableTransitionFence, client.fetchCatalogReadAt(T, uri, .POST, path, "{}", budget));
                executor.status = 200;
                executor.pad = true;
                try std.testing.expectError(error.InvalidTableTransitionFence, client.fetchCatalogReadAt(T, uri, .POST, path, "{}", budget));
                executor.pad = false;
                executor.body = try std.mem.concat(a, u8, &.{ "{\"unexpected\":true,", bytes[1..] });
                defer a.free(executor.body);
                try std.testing.expectError(error.InvalidTableTransitionFence, client.fetchCatalogReadAt(T, uri, .POST, path, "{}", budget));
            }
        }

        test "metadata route authority client preserves split barrier admission without misclassifying an unknown outcome" {
            const Executor = struct {
                status: u16 = 503,
                body: []const u8 = "TransitionOperationBusy",
                calls: usize = 0,

                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_statement_preparation));
                    self.calls += 1;
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
                }
            };
            var executor: Executor = .{};
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            _ = client.withInternalServiceAuth("cluster-secret", "cluster-a");
            const request: routes.StatementPreparationRequest = .{
                .table = 17,
                .name = "docs",
                .digest = @splat(1),
                .split_receiver = 9,
                .source_step = .{ .transition = 10, .attempt = 1, .destination = 11, .kind = .prepare, .boundary = routes.StatementSourceStep.keyDigest("m") },
            };
            const budget: RequestBudget = .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s };
            const uri = "http://127.0.0.1:9000";
            try std.testing.expectError(error.TransitionOperationBusy, client.fetchStatementSource(uri, request, budget));
            executor.body = "unclassified";
            try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchStatementSource(uri, request, budget));
            executor.status = 409;
            try std.testing.expectError(error.InvalidTableTransitionFence, client.fetchStatementSource(uri, request, budget));
            try std.testing.expectEqual(3, executor.calls);
        }

        test "metadata route authority client forwards the query and decodes a route plan" {
            const Executor = struct {
                publication_pending: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_await_route));
                    _ = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
                    const parsed = try std.json.parseFromSlice(metadata_api.CatalogRouteResolveRequest, alloc, req.body, .{});
                    defer parsed.deinit();
                    try std.testing.expectEqualStrings("docs", parsed.value.query.table_name);
                    try std.testing.expectEqual(metadata_api.CatalogRouteSelector.key, parsed.value.query.selector);
                    try std.testing.expectEqualStrings("row-17", parsed.value.query.key);
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if (self.publication_pending) return .{
                        .status = 503,
                        .body = try alloc.dupe(u8, "CatalogPublicationProofPending"),
                    };
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"disposition":"found","token":{"metadata_group_id":1,"revision":9},"plan":{"metadata_group_id":1,"metadata_incarnation":null,"catalog_revision":9,"table_id":7,"topology_epoch":3,"groups":[{"group_id":71,"range_id":4,"identity_namespace":{"table_id":7,"shard_id":71,"range_id":4}}]}}
                        ),
                    };
                }
            };

            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            var result = try client.awaitCatalogRoute(
                "http://127.0.0.1:9000",
                .{ .query = .{ .table_name = "docs", .selector = .key, .key = "row-17" } },
                .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
            );
            defer result.deinit();
            try std.testing.expectEqual(metadata_api.CatalogRouteResolveResult.Disposition.found, result.value.disposition);
            try std.testing.expectEqual(@as(u64, 71), result.value.plan.?.groups[0].group_id);
            executor.publication_pending = true;
            try std.testing.expectError(error.CatalogRoutingUnavailable, client.awaitCatalogRoute(
                "http://127.0.0.1:9000",
                .{ .query = .{ .table_name = "docs", .selector = .key, .key = "row-17" } },
                .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s },
            ));
        }

        test "metadata http client uses the reallocation route and maps upgrade gating" {
            const UpgradeRequiredExecutor = struct {
                fn executor(_: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_reallocate));
                    return .{
                        .status = 503,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "metadata voter upgrade required"),
                    };
                }
            };

            var executor = UpgradeRequiredExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.ReallocationProtocolUpgradeRequired,
                client.triggerReallocate("http://127.0.0.1:9000"),
            );
        }

        test "metadata node registration distinguishes definite decoder preflight from unknown rejection" {
            const ResponseExecutor = struct {
                status: u16,
                body: []const u8 = "upgrade required",
                fail_transport: bool = false,
                outcome: ?[]const u8 = null,
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_nodes));
                    if (self.fail_transport) return error.EndOfStream;
                    if (self.outcome) |outcome| return @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, self.status, self.body, &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = outcome },
                    });
                    return .{
                        .status = self.status,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, self.body),
                    };
                }
            };
            var upgrade = ResponseExecutor{ .status = 426 };
            var client = MetadataHttpClient.init(std.testing.allocator, upgrade.executor());
            try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, client.upsertNode("http://127.0.0.1:9000", "{}"));
            try std.testing.expectEqual(@as(usize, 1), upgrade.calls);

            var unknown = ResponseExecutor{ .status = 400 };
            client = MetadataHttpClient.init(std.testing.allocator, unknown.executor());
            try std.testing.expectError(error.InvalidNodeRegistrationRequest, client.upsertNode("http://127.0.0.1:9000", "{}"));
            try std.testing.expectEqual(@as(usize, 1), unknown.calls);

            var partial = ResponseExecutor{ .status = 503, .body = "metadata registration outcome unknown" };
            client = MetadataHttpClient.init(std.testing.allocator, partial.executor());
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.upsertNode("http://127.0.0.1:9000", "{}"));
            try std.testing.expectEqual(@as(usize, 1), partial.calls);

            var interrupted = ResponseExecutor{ .status = 503, .fail_transport = true };
            client = MetadataHttpClient.init(std.testing.allocator, interrupted.executor());
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.upsertNode("http://127.0.0.1:9000", "{}"));
            try std.testing.expectEqual(@as(usize, 1), interrupted.calls);
            for ([_]ResponseExecutor{
                .{ .status = 503, .body = "upstream unavailable" },
                .{ .status = 504 },
                .{ .status = 426, .outcome = routes.Routes.raft_mutation_outcome_unknown },
                .{ .status = 202, .outcome = routes.Routes.raft_mutation_outcome_not_proposed },
            }) |failure| {
                var ambiguous = failure;
                client = MetadataHttpClient.init(std.testing.allocator, ambiguous.executor());
                try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.upsertNode("http://127.0.0.1:9000", "{}"));
                try std.testing.expectEqual(@as(usize, 1), ambiguous.calls);
            }
            var unavailable = ResponseExecutor{ .status = 503, .outcome = routes.Routes.raft_mutation_outcome_not_applied };
            client = MetadataHttpClient.init(std.testing.allocator, unavailable.executor());
            try std.testing.expectError(error.MetadataMutationNotApplied, client.upsertNode("http://127.0.0.1:9000", "{}"));
            try std.testing.expectEqual(@as(usize, 1), unavailable.calls);
        }

        test "store root readiness accepts only authenticated complete decoder proof" {
            const ResponseExecutor = struct {
                status: u16,
                body: []const u8,
                signing: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, if (self.signing) routes.Routes.internal_store_root_signing_readiness else routes.Routes.internal_store_root_readiness));
                    try std.testing.expectEqualStrings("", req.body);
                    return .{
                        .status = self.status,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, self.body),
                    };
                }
            };
            const cases = [_]struct { status: u16, body: []const u8, result: ?u16, err: ?anyerror }{
                .{ .status = 200, .body = "{\"activated_version\":17}", .result = 17, .err = null },
                .{ .status = 200, .body = "{\"activated_version\":100}", .result = 100, .err = null },
                .{ .status = 404, .body = "", .result = 0, .err = null },
                .{ .status = 405, .body = "", .result = 0, .err = null },
                .{ .status = 426, .body = "", .result = 0, .err = null },
                .{ .status = 200, .body = "{\"activated_version\":16}", .result = null, .err = error.InvalidStoreRootReadinessResponse },
                .{ .status = 200, .body = "not json", .result = null, .err = error.InvalidStoreRootReadinessResponse },
                .{ .status = 200, .body = "{\"activated_version\":17,\"padding\":\"" ++ (z17RepeatString("x", 1024)) ++ "\"}", .result = null, .err = error.InvalidStoreRootReadinessResponse },
                .{ .status = 503, .body = "", .result = null, .err = error.StoreRootReadinessUnavailable },
            };
            for (cases) |case| {
                var executor = ResponseExecutor{ .status = case.status, .body = case.body };
                var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
                if (case.err) |expected| {
                    try std.testing.expectError(expected, client.storeRootActivatedVersion("http://127.0.0.1:9000"));
                } else {
                    try std.testing.expectEqual(case.result.?, try client.storeRootActivatedVersion("http://127.0.0.1:9000"));
                }
            }
            const signing_cases = [_]struct { status: u16, body: []const u8, result: ?bool, err: ?anyerror }{
                .{ .status = 200, .body = "{\"activated_version\":18}", .result = true, .err = null },
                .{ .status = 200, .body = "{\"activated_version\":17}", .result = null, .err = error.InvalidStoreRootReadinessResponse },
                .{ .status = 404, .body = "", .result = false, .err = null },
                .{ .status = 426, .body = "", .result = false, .err = null },
                .{ .status = 200, .body = "{\"activated_version\":18,\"padding\":\"" ++ (z17RepeatString("x", 1024)) ++ "\"}", .result = null, .err = error.InvalidStoreRootReadinessResponse },
                .{ .status = 503, .body = "", .result = null, .err = error.StoreRootReadinessUnavailable },
            };
            for (signing_cases) |case| {
                var executor = ResponseExecutor{ .status = case.status, .body = case.body, .signing = true };
                var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
                if (case.err) |expected| {
                    try std.testing.expectError(expected, client.storeRootSigningReadiness("http://127.0.0.1:9000"));
                } else {
                    try std.testing.expectEqual(case.result.?, try client.storeRootSigningReadiness("http://127.0.0.1:9000"));
                }
            }
        }

        test "system catalog schema reader readiness client rejects incomplete and ambiguous replies" {
            const Executor = struct {
                status: u16,
                body: []const u8,
                fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, request.method);
                    try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.internal_schema_reader_readiness));
                    try std.testing.expectEqualStrings("", request.body);
                    return .{ .status = self.status, .content_type = try a.dupe(u8, "application/json"), .body = try a.dupe(u8, self.body) };
                }
            };
            const cases = [_]struct { status: u16, body: []const u8, result: ?bool = null, err: ?anyerror = null }{
                .{ .status = 200, .body = std.fmt.comptimePrint("{{\"activated_version\":{d}}}", .{topology_protocol.schema_reader_admission_version}), .result = true },
                .{ .status = 200, .body = std.fmt.comptimePrint("{{\"activated_version\":{d}}}", .{topology_protocol.schema_reader_admission_version + 1}), .result = true },
                .{ .status = 404, .body = "", .result = false },
                .{ .status = 405, .body = "", .result = false },
                .{ .status = 426, .body = "", .result = false },
                .{ .status = 503, .body = "", .err = error.SchemaReaderReadinessUnavailable },
                .{ .status = 200, .body = std.fmt.comptimePrint("{{\"activated_version\":{d}}}", .{topology_protocol.schema_reader_admission_version - 1}), .err = error.InvalidSchemaReaderReadinessResponse },
                .{ .status = 200, .body = "not json", .err = error.InvalidSchemaReaderReadinessResponse },
                .{ .status = 200, .body = z17RepeatString("x", 1025), .err = error.InvalidSchemaReaderReadinessResponse },
            };
            for (cases) |case| {
                var executor: Executor = .{ .status = case.status, .body = case.body };
                var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
                if (case.err) |expected| {
                    try std.testing.expectError(expected, client.schemaReaderReadiness("http://127.0.0.1:9000"));
                } else try std.testing.expectEqual(case.result.?, try client.schemaReaderReadiness("http://127.0.0.1:9000"));
            }
        }

        test "metadata http client sends bounded restore progress synchronization pages" {
            const RecordingExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(
                        u8,
                        req.uri,
                        routes.Routes.internal_restore_progress_sync,
                    ));
                    try ant_json.testing.expectEqualJsonText(
                        alloc,
                        "{\"upserts\":[],\"removals\":[{\"table_id\":1,\"node_id\":2,\"group_id\":7001}]}",
                        req.body,
                    );
                    return .{
                        .status = 202,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "accepted"),
                    };
                }
            };

            var executor = RecordingExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try client.syncRestoreProgress(
                "http://127.0.0.1:9000",
                "{\"upserts\":[],\"removals\":[{\"table_id\":1,\"node_id\":2,\"group_id\":7001}]}",
            );
            try std.testing.expectEqual(@as(usize, 1), executor.calls);

            const oversized = try std.testing.allocator.alloc(
                u8,
                metadata_table_manager.max_restore_progress_sync_body_bytes + 1,
            );
            defer std.testing.allocator.free(oversized);
            try std.testing.expectError(
                error.RestoreProgressSyncRequestTooLarge,
                client.syncRestoreProgress("http://127.0.0.1:9000", oversized),
            );
            try std.testing.expectEqual(@as(usize, 1), executor.calls);
        }

        test "metadata http client does not replay reallocation after ambiguous transport failures" {
            const AmbiguousExecutor = struct {
                failure: anyerror,
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    self.attempts += 1;
                    return self.failure;
                }
            };

            const failures = [_]anyerror{
                error.HttpConnectionClosing,
                error.ConnectionResetByPeer,
                error.BrokenPipe,
                error.EndOfStream,
                error.ConnectionTimedOut,
                error.Timeout,
                error.Canceled,
                error.DeadlineExceeded,
                error.InvalidResponse,
                error.OutOfMemory,
            };
            for (failures) |failure| {
                var executor = AmbiguousExecutor{ .failure = failure };
                var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
                try std.testing.expectError(
                    error.ReallocationOutcomeUnknown,
                    client.triggerReallocate("http://127.0.0.1:9000"),
                );
                try std.testing.expectEqual(@as(usize, 1), executor.attempts);
            }
        }

        test "metadata changefeed state transport replays fenced reads after transport loss" {
            const Executor = struct {
                calls: usize = 0,
                recover: bool = true,

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    if (self.calls == 1 or !self.recover) return error.ConnectionResetByPeer;
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{}") };
                }
            };
            var executor: Executor = .{};
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            const endpoint = @import("../api/changefeed_metadata.zig").path;
            const uri = "http://127.0.0.1:9000";
            var reply = try client.accessFencedCatalog(struct {}, uri, endpoint, 4096, false, null, .{}, .{});
            reply.deinit();
            try std.testing.expectEqual(@as(usize, 2), executor.calls);

            executor = .{ .recover = false };
            try std.testing.expectError(error.ReadUnavailable, client.accessFencedCatalog(struct {}, uri, endpoint, 4096, false, null, .{}, .{}));

            executor = .{};
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessFencedCatalog(struct {}, uri, endpoint, 4096, true, null, .{}, .{}));
            try std.testing.expectEqual(@as(usize, 1), executor.calls);
        }

        test "metadata http client never replays ambiguous lifecycle writes" {
            const Executor = struct {
                calls: usize = 0,
                malformed: bool = false,

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(req.delivery_tracker != null);
                    self.calls += 1;
                    if (!self.malformed) return error.ConnectionResetByPeer;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, "{"),
                    };
                }
            };
            var executor = Executor{};
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            const uri = "http://metadata.test";
            const unknown = error.MetadataMutationOutcomeUnknown;
            try std.testing.expectError(unknown, client.createTable(uri, "docs", "{}"));
            try std.testing.expectError(unknown, client.dropTable(uri, "docs"));
            try std.testing.expectError(unknown, client.dropTableExact(uri, "docs"));
            try std.testing.expectError(unknown, client.putArtifactEnrichment(uri, "docs", "chunks", "{}"));
            try std.testing.expectError(unknown, client.deleteArtifactEnrichment(uri, "docs", "chunks"));
            try std.testing.expectError(unknown, client.restoreTable(uri, "docs", "{}"));
            try std.testing.expectError(unknown, client.restoreExtensions(uri, "{}"));
            try std.testing.expectError(unknown, client.dropExtension(uri, "test", "{}"));
            try std.testing.expectError(unknown, client.installExtension(uri, "test", "{}"));
            try std.testing.expectError(unknown, client.updateExtension(uri, "test", "{}"));
            try std.testing.expectError(unknown, client.configureExtension(uri, "test", "{}"));
            try std.testing.expectError(unknown, client.enableExtension(uri, "test"));
            try std.testing.expectError(unknown, client.disableExtension(uri, "test"));
            try std.testing.expectEqual(@as(usize, 13), executor.calls);
            executor.malformed = true;
            try std.testing.expectError(unknown, client.dropTableExact(uri, "docs"));
            try std.testing.expectError(unknown, client.installExtension(uri, "test", "{}"));
            try std.testing.expectEqual(@as(usize, 15), executor.calls);
        }

        test "public execution routing budgets reach the restore owner without replaying admitted writes" {
            const Capture = struct {
                const Mode = enum { expired, canceled, unsent, lost, accepted };
                listener: *http_common.RequestCancellation,
                mode: Mode,
                calls: usize = 0,
                transport_ms: u32 = 0,
                owner_ms: u32 = 0,
                observed_cancel: bool = false,
                authenticated: bool = false,

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    const delivery = req.delivery_tracker orelse return error.InvalidRequest;
                    self.authenticated = req.header(internal_service_auth.header_name) != null;
                    self.transport_ms = req.timeout_ms orelse return error.InvalidRequest;
                    const value = req.header(@import("antfly_public_limits").Execution.timeout_header) orelse return error.InvalidRequest;
                    self.owner_ms = try std.fmt.parseInt(u32, value, 10);
                    const signal = req.cancellation orelse return error.InvalidRequest;
                    self.listener.cancel();
                    self.observed_cancel = signal.isCancelled();
                    if (self.mode == .unsent) {
                        delivery.markNotSent();
                        return error.Cancelled;
                    }
                    delivery.markMayHaveBeenSent();
                    if (self.mode == .lost) return error.Cancelled;
                    return .{ .status = 202, .body = try alloc.dupe(u8, "accepted") };
                }
            };

            const start = 17 * std.time.ns_per_s;
            var sim = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = start });
            defer sim.deinit();
            for (std.enums.values(Capture.Mode)) |mode| {
                var listener: http_common.RequestCancellation = .{};
                if (mode == .canceled) listener.cancel();
                const signal = http_common.RequestCancellation.fromToken(listener.token());
                var capture: Capture = .{ .mode = mode, .listener = &listener };
                var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &capture, .vtable = &.{ .execute = Capture.execute } });
                _ = client.withInternalServiceAuth("metadata-client-test-service-secret", "cluster-a");
                const remaining_ns: u64 = switch (mode) {
                    .expired => 0,
                    .accepted => 10 * std.time.ns_per_s,
                    .unsent => 1,
                    .canceled, .lost => 137 * std.time.ns_per_ms,
                };
                const result = client.restoreTableWithBudget("http://metadata.test", "docs", "{}", .{
                    .deadline_ns = start + remaining_ns,
                    .io = sim.io(),
                    .cancellation = &signal,
                });
                switch (mode) {
                    .expired => try std.testing.expectError(error.Timeout, result),
                    .canceled => try std.testing.expectError(error.Cancelled, result),
                    .unsent => try std.testing.expectError(error.RaftMutationRequestNotSent, result),
                    .lost => try std.testing.expectError(error.MetadataMutationOutcomeUnknown, result),
                    .accepted => try result,
                }
                if (mode == .expired or mode == .canceled) {
                    try std.testing.expectEqual(@as(usize, 0), capture.calls);
                    continue;
                }
                try std.testing.expectEqual(@as(usize, 1), capture.calls);
                try std.testing.expect(capture.authenticated and capture.observed_cancel);
                const expected_ms: u32 = if (mode == .accepted) default_request_timeout_ms else if (mode == .unsent) 1 else 137;
                try std.testing.expectEqual(expected_ms, capture.transport_ms);
                try std.testing.expectEqual(lifecycleOwnerBudget(expected_ms), capture.owner_ms);
            }
        }

        test "metadata http client does not replay schema mutations after ambiguous transport failures" {
            const AmbiguousExecutor = struct {
                attempts: usize = 0,
                malformed: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(req.delivery_tracker != null);
                    const suffix: []const u8 = switch (req.method) {
                        .POST => "/internal/v1/tables/docs/schema:mutate",
                        .PUT => "/internal/v1/tables/docs/schema",
                        else => return error.UnexpectedMethod,
                    };
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, suffix));
                    self.attempts += 1;
                    if (self.malformed) return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, "{"),
                    };
                    return error.ConnectionResetByPeer;
                }
            };

            var executor = AmbiguousExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                client.mutateSchema(
                    "http://127.0.0.1:9000",
                    "docs",
                    .merge_patch,
                    "{\"description\":\"patched\"}",
                    1,
                ),
            );
            try std.testing.expectEqual(@as(usize, 1), executor.attempts);
            const uri = "http://127.0.0.1:9000";
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.updateSchema(uri, "docs", "{}"));
            try std.testing.expectEqual(@as(usize, 2), executor.attempts);
            executor.malformed = true;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.mutateSchema(uri, "docs", .replace, "{}", null));
            try std.testing.expectEqual(@as(usize, 3), executor.attempts);
        }

        test "metadata http client retries reallocation only before connection admission" {
            const PreAdmissionExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    self.attempts += 1;
                    if (self.attempts == 1) return error.ConnectionRefused;
                    return .{ .status = 202 };
                }
            };

            var executor = PreAdmissionExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try client.triggerReallocate("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(usize, 2), executor.attempts);
        }

        test "metadata http client bounds mutation authority retry-after delay" {
            var one_second = [_]http_common.Header{.{
                .name = @constCast("Retry-After"),
                .value = @constCast(" 1 "),
            }};
            try std.testing.expectEqual(
                @as(u64, std.time.ns_per_s),
                MetadataHttpClient.metadataAuthorityRetryDelayNs(.{ .status = 503, .headers = one_second[0..] }),
            );

            var excessive = [_]http_common.Header{.{
                .name = @constCast("retry-after"),
                .value = @constCast("999999999999"),
            }};
            try std.testing.expectEqual(
                max_mutation_authority_retry_delay_ns,
                MetadataHttpClient.metadataAuthorityRetryDelayNs(.{ .status = 503, .headers = excessive[0..] }),
            );

            var invalid = [_]http_common.Header{.{
                .name = @constCast("Retry-After"),
                .value = @constCast("tomorrow"),
            }};
            try std.testing.expectEqual(
                default_mutation_authority_retry_delay_ns,
                MetadataHttpClient.metadataAuthorityRetryDelayNs(.{ .status = 503, .headers = invalid[0..] }),
            );
        }

        test "metadata http client replays reallocation only with explicit mutation non-admission proof" {
            const ProofKind = enum { mutation_not_admitted, broad_authority_hint, proxy_failure, gateway_timeout, conflicting_outcome, malformed_success };
            const ProofExecutor = struct {
                proof: ProofKind,
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn rejectionResponse(
                    alloc: std.mem.Allocator,
                    header_name: []const u8,
                    header_value: []const u8,
                ) !http_common.HttpResponse {
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    headers[0] = .{
                        .name = try alloc.dupe(u8, header_name),
                        .value = &.{},
                    };
                    errdefer headers[0].deinit(alloc);
                    headers[0].value = try alloc.dupe(u8, header_value);
                    const body = try alloc.dupe(u8, "metadata authority unavailable");
                    errdefer alloc.free(body);
                    return .{ .status = 503, .headers = headers, .body = body };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    self.attempts += 1;
                    if (self.attempts > 1) return .{ .status = 202 };
                    return switch (self.proof) {
                        .mutation_not_admitted => try rejectionResponse(
                            alloc,
                            http_common.metadata_mutation_not_admitted_header,
                            http_common.metadata_mutation_not_admitted_value,
                        ),
                        .broad_authority_hint => try rejectionResponse(
                            alloc,
                            http_common.metadata_not_leader_header,
                            http_common.metadata_not_leader_value,
                        ),
                        .proxy_failure => .{ .status = 503, .body = try alloc.dupe(u8, "service unavailable") },
                        .gateway_timeout => .{ .status = 504 },
                        .conflicting_outcome => try @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, 503, routes.Routes.reallocation_upgrade_required, &.{
                            .{ .name = http_common.metadata_mutation_not_admitted_header, .value = http_common.metadata_mutation_not_admitted_value },
                            .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_unknown },
                        }),
                        .malformed_success => try @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, 202, "accepted", &.{
                            .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_committed },
                            .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_not_proposed },
                        }),
                    };
                }
            };

            var proved = ProofExecutor{ .proof = .mutation_not_admitted };
            var proved_client = MetadataHttpClient.init(std.testing.allocator, proved.executor());
            try proved_client.triggerReallocate("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(usize, 2), proved.attempts);

            for ([_]ProofKind{ .broad_authority_hint, .proxy_failure, .gateway_timeout, .conflicting_outcome, .malformed_success }) |proof| {
                var ambiguous = ProofExecutor{ .proof = proof };
                var ambiguous_client = MetadataHttpClient.init(std.testing.allocator, ambiguous.executor());
                try std.testing.expectError(
                    error.ReallocationOutcomeUnknown,
                    ambiguous_client.triggerReallocate("http://127.0.0.1:9000"),
                );
                try std.testing.expectEqual(@as(usize, 1), ambiguous.attempts);
                for ([_]bool{ false, true }) |split| {
                    var transition = ProofExecutor{ .proof = proof };
                    var client = MetadataHttpClient.init(std.testing.allocator, transition.executor());
                    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, if (split)
                        client.requestTableSplit("http://127.0.0.1:9000", "docs", "{}")
                    else
                        client.requestTableMerge("http://127.0.0.1:9000", "docs", "{}"));
                    try std.testing.expectEqual(1, transition.attempts);
                }
            }
        }

        test "metadata http client requests a non-cacheable linearizable head fence" {
            const FenceExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expectEqualStrings(
                        "http://127.0.0.1:9000/internal/v1/catalog/linearizable-head",
                        req.uri,
                    );
                    try ant_json.testing.expectEqualJsonText(alloc, "{}", req.body);
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":18}
                        ),
                    };
                }
            };

            var executor = FenceExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            const head = try client.fetchLinearizableHead("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(u64, 91), head.metadata_group_id);
            try std.testing.expectEqual(@as(u64, 18), head.metadata_epoch);
            try std.testing.expectEqual(@as(usize, 1), executor.calls);
        }

        test "restore staging authority client is signed bounded and fails closed on mismatched scope" {
            const staging = @import("restore_staging.zig");
            const Fake = struct {
                status: u16 = 200,
                wrong_node: bool = false,
                calls: usize = 0,
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    try std.testing.expectEqualStrings("http://metadata/internal/v1/catalog/restore-staging-authority", req.uri);
                    try std.testing.expect(req.header(internal_service_auth.header_name) != null);
                    var input = try std.json.parseFromSlice(staging.AuthorityRequest, alloc, req.body, .{});
                    defer input.deinit();
                    try input.value.validate();
                    try std.testing.expectEqual(@as(?usize, if (input.value.include_plan) staging.max_encoded_bytes * 2 + 4096 else 4096), req.max_response_bytes);
                    return .{ .status = self.status, .body = try std.json.Stringify.valueAlloc(alloc, staging.AuthorityResponse{
                        .node_id = if (self.wrong_node) input.value.node_id + 1 else input.value.node_id,
                        .plan_id = input.value.plan_id,
                        .metadata_group_id = 77,
                        .metadata_incarnation = "11111111111111111111111111111111".*,
                        .metadata_epoch = 2,
                        .progress = .{ .state = .published, .revision = 9 },
                        .receipt = if (input.value.receipt != null) @splat(255) else null,
                    }, .{}) };
                }
            };
            var fake: Fake = .{};
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
            _ = client.withInternalServiceAuth("metadata-client-test-service-secret", "cluster-a");
            const input: staging.AuthorityRequest = .{ .node_id = 4, .plan_id = @splat(255), .receipt = .{ .state = .validating, .owner_group = 301 } };
            var result = try client.fetchRestoreStagingAuthority("http://metadata", input, null);
            defer result.deinit();
            try std.testing.expectEqual(staging.State.published, result.value.progress.?.state);
            try std.testing.expectEqual(@as(staging.Digest, @splat(255)), result.value.receipt.?);
            fake.wrong_node = true;
            try std.testing.expectError(error.InvalidRestoreStaging, client.fetchRestoreStagingAuthority("http://metadata", input, null));
            fake.status = 403;
            try std.testing.expectError(error.RestoreStagingScopeChanged, client.fetchRestoreStagingAuthority("http://metadata", input, null));
            fake.status = 501;
            try std.testing.expectError(error.UnsupportedOperation, client.fetchRestoreStagingAuthority("http://metadata", input, null));
            var invalid = input;
            invalid.node_id = 0;
            try std.testing.expectError(error.InvalidArgument, client.fetchRestoreStagingAuthority("http://metadata", invalid, null));
            try std.testing.expectEqual(@as(usize, 4), fake.calls);
        }

        test "metadata http client signs internal routes without leaking authority to public routes" {
            const CaptureExecutor = struct {
                internal_calls: usize = 0,
                public_calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    var service_headers: usize = 0;
                    for (req.headers) |header| {
                        if (!std.ascii.eqlIgnoreCase(header.name, internal_service_auth.header_name)) continue;
                        service_headers += 1;
                        try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, header.value, "."));
                    }
                    // Use the route contract as the oracle. Both head
                    // selectors now require service authority.
                    if (std.mem.endsWith(u8, req.uri, routes.Routes.health)) {
                        self.public_calls += 1;
                        try std.testing.expectEqual(@as(usize, 0), service_headers);
                    } else {
                        try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.head) or
                            std.mem.endsWith(u8, req.uri, routes.Routes.internal_linearizable_head));
                        self.internal_calls += 1;
                        try std.testing.expectEqual(@as(usize, 1), service_headers);
                    }
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":18}
                        ),
                    };
                }
            };

            var executor = CaptureExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            _ = client.withInternalServiceAuth("metadata-client-test-service-secret", "cluster-a");
            _ = try client.fetchHead("http://127.0.0.1:9000");
            _ = try client.fetchLinearizableHead("http://127.0.0.1:9000");
            var health = try client.executeWithRetry(.{ .method = .GET, .uri = "http://127.0.0.1:9000" ++ routes.Routes.health });
            defer health.deinit(client.alloc);
            try std.testing.expectEqual(@as(usize, 1), executor.public_calls);
            try std.testing.expectEqual(@as(usize, 2), executor.internal_calls);
        }

        test "metadata http client releases catalog retry scratch under the caller budget" {
            const Executor = struct {
                fn execute(_: *anyopaque, a: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    // Headers allocated last prevent a region's last-allocation
                    // fast path from reclaiming the body when the response dies.
                    const body = try a.alloc(u8, 16 * 1024);
                    errdefer a.free(body);
                    @memset(body, 'x');
                    const headers = try a.alloc(http_common.Header, 1);
                    errdefer a.free(headers);
                    const key = try a.dupe(u8, "server");
                    errdefer a.free(key);
                    headers[0] = .{ .name = key, .value = try a.dupe(u8, "test") };
                    return .{ .status = 503, .body = body, .headers = headers };
                }
            };
            var ignored: u8 = 0;
            var memory: @import("antfly_local_sources").sql_memory_budget = .{ .backing = std.testing.allocator, .limit = 64 * 1024 };
            var request = std.heap.ArenaAllocator.init(memory.allocator());
            defer request.deinit();
            var client = MetadataHttpClient.init(request.allocator(), .{ .ptr = &ignored, .vtable = &.{ .execute = Executor.execute } });
            for (0..32) |_| {
                try std.testing.expectError(error.NotLeader, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
            }
            try std.testing.expectEqual(@as(usize, 0), memory.live);
            memory.limit = 8 * 1024;
            try std.testing.expectError(error.OutOfMemory, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
            try std.testing.expectEqual(@as(usize, 0), memory.live);
        }

        test "metadata http client requires a unique recognized SQL snapshot version" {
            var headers = [_]http_common.Header{
                .{ .name = @constCast("X-Antfly-Catalog-SQL-Snapshots"), .value = @constCast(" 2\t") },
                .{ .name = @constCast(MetadataHttpClient.sql_snapshot_header), .value = @constCast("2") },
            };
            try std.testing.expectEqual(@as(u8, 0), MetadataHttpClient.sqlSnapshotVersion(.{ .status = 200 }));
            try std.testing.expectEqual(@as(u8, 2), MetadataHttpClient.sqlSnapshotVersion(.{ .status = 200, .headers = headers[0..1] }));
            try std.testing.expectEqual(@as(u8, 0), MetadataHttpClient.sqlSnapshotVersion(.{ .status = 200, .headers = &headers }));
            for ([_][]const u8{ "1", "", "0", "3", "1, 2", "02" }) |value| {
                headers[0].value = @constCast(value);
                const expected: u8 = if (std.mem.eql(u8, value, "1")) 1 else 0;
                try std.testing.expectEqual(expected, MetadataHttpClient.sqlSnapshotVersion(.{ .status = 200, .headers = headers[0..1] }));
            }
        }

        test "metadata http client v0.2 snapshot fallback preserves proof budget and cancellation" {
            const Capture = struct {
                linearizable: bool,
                cancel_probe: bool = false,
                cancellation: *http_common.RequestCancellation,
                probes: usize = 0,
                legacy_reads: usize = 0,
                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(req.timeout_ms.? <= 1000);
                    if (std.mem.endsWith(u8, req.uri, snapshot_transfer.path)) {
                        self.probes += 1;
                        if (self.cancel_probe) self.cancellation.cancel();
                        return .{ .status = 404, .body = try alloc.dupe(u8, "unknown route") };
                    }
                    self.legacy_reads += 1;
                    if (self.linearizable) {
                        try std.testing.expectEqual(@TypeOf(req.method).POST, req.method);
                        try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_linearizable_snapshot));
                    } else {
                        try std.testing.expectEqual(@TypeOf(req.method).GET, req.method);
                        try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.admin_snapshot));
                    }
                    return .{ .status = 200, .body = try alloc.dupe(u8, "{\"status\":{\"metadata_group_id\":91,\"metadata_epoch\":3,\"metrics\":{}},\"tables\":[],\"ranges\":[],\"stores\":[],\"placement_intents\":[],\"split_transitions\":[],\"merge_transitions\":[]}") };
                }
            };
            for ([_]bool{ false, true }) |linearizable| for ([_]bool{ false, true }) |cancel_probe| {
                var cancellation: http_common.RequestCancellation = .{};
                var capture: Capture = .{ .linearizable = linearizable, .cancel_probe = cancel_probe, .cancellation = &cancellation };
                var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &capture, .vtable = &.{ .execute = Capture.execute } });
                const budget: RequestBudget = .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s, .cancellation = &cancellation };
                const result = client.fetchPagedSnapshot("http://metadata.invalid", true, linearizable, budget);
                if (cancel_probe) {
                    try std.testing.expectError(error.Cancelled, result);
                    try std.testing.expectEqual(@as(usize, 0), capture.legacy_reads);
                } else {
                    var parsed = try result;
                    defer parsed.deinit();
                    try std.testing.expectEqual(@as(u64, 91), parsed.value.status.metadata_group_id);
                    try std.testing.expectEqual(@as(usize, 1), capture.legacy_reads);
                }
                try std.testing.expectEqual(@as(usize, 1), capture.probes);
            };
        }

        test "metadata http client paged snapshot bounds admission and releases after cancellation" {
            const Capture = struct {
                const Mode = enum { complete, cancel, exhausted, cancel_final, cancel_release, revoke_release, expire_release, oversized_control, lost_route, lost_method, denied, missing_size, empty_page, duplicate_token, invalid_token, switched_token };
                mode: Mode,
                cancellation: *http_common.RequestCancellation,
                clock: *@import("vopr").vopr_io.VoprIo,
                captures: usize = 0,
                continuations: usize = 0,
                releases: usize = 0,
                release_token: ?u64 = null,

                fn poll(_: *const anyopaque) bool {
                    return false;
                }

                fn renew(raw: *const anyopaque) !void {
                    const self: *const @This() = @ptrCast(@alignCast(raw));
                    if (self.releases != 0) return error.RowPolicyDenied;
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    // A missing continuation must never issue a v0.2 read.
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, snapshot_transfer.path));
                    var request = try std.json.parseFromSlice(snapshot_transfer.Request, alloc, req.body, .{});
                    defer request.deinit();
                    try std.testing.expect(request.value.control);
                    if (request.value.release) {
                        // Check the attempted token outside best-effort cleanup.
                        self.release_token = request.value.token;
                        try std.testing.expect(req.cancellation == null);
                        try std.testing.expect(req.timeout_ms.? <= 1000);
                        self.releases += 1;
                        if (self.mode == .cancel_release) self.cancellation.cancel();
                        if (self.mode == .expire_release) self.clock.monotonic_ns += std.time.ns_per_s;
                        return .{ .status = 200, .body = try alloc.dupe(u8, "") };
                    }
                    try std.testing.expectEqual(@as(?usize, snapshot_transfer.page_bytes), req.max_response_bytes);
                    if (request.value.token == 0) {
                        self.captures += 1;
                        if (self.captures == 1 or self.mode == .exhausted) {
                            const headers = try alloc.alloc(http_common.Header, 1);
                            headers[0] = .{ .name = try alloc.dupe(u8, "Retry-After"), .value = try alloc.dupe(u8, "0") };
                            return .{ .status = 503, .headers = headers, .body = try alloc.dupe(u8, "capacity exhausted") };
                        }
                    } else {
                        self.continuations += 1;
                        try std.testing.expectEqual(@as(u64, 2), request.value.token);
                        try std.testing.expectEqual(@as(usize, 1), request.value.offset);
                        switch (self.mode) {
                            .lost_route => return .{ .status = 404 },
                            .lost_method => return .{ .status = 405 },
                            .denied => return @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, 403, "denied", &.{
                                .{ .name = http_common.metadata_not_leader_header, .value = http_common.metadata_not_leader_value },
                            }),
                            .cancel_final => self.cancellation.cancel(),
                            else => {},
                        }
                    }
                    const snapshot =
                        \\{"status":{"metadata_group_id":91,"metadata_epoch":3,"metrics":{}},"tables":[],"ranges":[],"stores":[],"placement_intents":[],"split_transitions":[],"merge_transitions":[]}
                    ;
                    const headers = try alloc.alloc(http_common.Header, if (self.mode == .missing_size) 1 else 2);
                    const token: []const u8 = switch (self.mode) {
                        .invalid_token => "2_0",
                        .switched_token => if (request.value.token != 0) "4" else "2",
                        else => "2",
                    };
                    headers[0] = .{ .name = try alloc.dupe(u8, "X-Antfly-Snapshot-Token"), .value = try alloc.dupe(u8, token) };
                    const size: usize = if (self.mode == .oversized_control) snapshot_transfer.control_snapshot_bytes + 1 else snapshot.len;
                    if (headers.len == 2) headers[1] = if (self.mode == .duplicate_token)
                        .{ .name = try alloc.dupe(u8, "x-antfly-snapshot-token"), .value = try alloc.dupe(u8, "4") }
                    else
                        .{ .name = try alloc.dupe(u8, "X-Antfly-Snapshot-Bytes"), .value = try std.fmt.allocPrint(alloc, "{d}", .{size}) };
                    if (self.mode == .cancel) self.cancellation.cancel();
                    const page: []const u8 = if (request.value.token == 0) snapshot[0..1] else snapshot[1..];
                    return .{ .status = 200, .headers = headers, .body = try alloc.dupe(u8, if (self.mode == .empty_page) "" else page) };
                }
            };
            for (std.enums.values(Capture.Mode)) |mode| {
                var sim = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 17 * std.time.ns_per_s });
                defer sim.deinit();
                var cancellation = http_common.RequestCancellation{};
                var capture: Capture = .{ .mode = mode, .cancellation = &cancellation, .clock = &sim };
                if (mode == .revoke_release) cancellation = .fromToken(.{ .ptr = &capture, .is_cancelled_fn = Capture.poll, .check_fn = Capture.renew });
                var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &capture, .vtable = &.{ .execute = Capture.execute } });
                const budget: RequestBudget = .{ .deadline_ns = 18 * std.time.ns_per_s, .io = sim.io(), .cancellation = &cancellation };
                const result = client.fetchPagedSnapshot("http://metadata.invalid", true, false, budget);
                switch (mode) {
                    .complete => {
                        var parsed = try result;
                        defer parsed.deinit();
                        try std.testing.expectEqual(@as(u64, 91), parsed.value.status.metadata_group_id);
                    },
                    .cancel, .cancel_final, .cancel_release => try std.testing.expectError(error.Cancelled, result),
                    .revoke_release => try std.testing.expectError(error.RowPolicyDenied, result),
                    .expire_release => try std.testing.expectError(error.Timeout, result),
                    .lost_route, .lost_method => try std.testing.expectError(error.CatalogGenerationChanged, result),
                    .denied => try std.testing.expectError(error.Forbidden, result),
                    .exhausted => try std.testing.expectError(error.ResourceTemporarilyUnavailable, result),
                    .oversized_control, .missing_size, .empty_page, .duplicate_token, .invalid_token, .switched_token => try std.testing.expectError(error.InvalidResponse, result),
                }
                const no_token = mode == .exhausted or mode == .duplicate_token or mode == .invalid_token;
                const first_page_only = no_token or mode == .cancel or mode == .oversized_control or mode == .missing_size or mode == .empty_page;
                try std.testing.expectEqual(@as(usize, if (first_page_only) 0 else 1), capture.continuations);
                try std.testing.expectEqual(@as(usize, if (no_token) 0 else 1), capture.releases);
                try std.testing.expectEqual(@as(?u64, if (no_token) null else 2), capture.release_token);
                try std.testing.expectEqual(@as(usize, if (mode == .exhausted) max_snapshot_admission_retries + 1 else 2), capture.captures);
            }
        }

        test "metadata http client fetches one bounded linearizable snapshot" {
            const FenceExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expectEqualStrings(
                        "http://127.0.0.1:9000/internal/v1/catalog/linearizable-snapshot",
                        req.uri,
                    );
                    try std.testing.expectEqual(@as(?u32, linearizable_snapshot_request_timeout_ms), req.timeout_ms);
                    try ant_json.testing.expectEqualJsonText(alloc, "{}", req.body);
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"status":{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":3,"metrics":{}},"tables":[],"ranges":[],"stores":[],"placement_intents":[],"split_transitions":[],"merge_transitions":[]}
                        ),
                    };
                }
            };

            var executor = FenceExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            var snapshot = try client.fetchLinearizableSnapshot("http://127.0.0.1:9000", null);
            defer snapshot.deinit();
            try std.testing.expectEqual(@as(u64, 91), snapshot.value.status.metadata_group_id);
            try std.testing.expectEqual(@as(u64, 3), snapshot.value.status.metadata_epoch);
            try std.testing.expectEqual(@as(usize, 1), executor.calls);
        }

        test "stamped definition replacement falls back to v0.2 text route" {
            const LegacyExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    try std.testing.expectEqual(http_common.Method.PUT, req.method);
                    if (self.calls == 1) {
                        try std.testing.expect(std.mem.endsWith(u8, req.uri, "/definition:stamped"));
                        return .{ .status = 404, .body = try alloc.dupe(u8, "not found") };
                    }
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, "/definition"));
                    return .{ .status = 202, .body = try alloc.dupe(u8, "accepted") };
                }
            };

            var probe_executor = LegacyExecutor{};
            var probe_client = MetadataHttpClient.init(std.testing.allocator, probe_executor.executor());
            try std.testing.expect((try probe_client.tryReplaceTableDefinitionStamped(
                "http://127.0.0.1:9000",
                "docs",
                "{}",
            )) == null);
            try std.testing.expectEqual(@as(usize, 1), probe_executor.calls);

            var executor = LegacyExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expect((try client.replaceTableDefinitionStamped(
                "http://127.0.0.1:9000",
                "docs",
                "{}",
            )) == null);
            try std.testing.expectEqual(@as(usize, 2), executor.calls);
        }

        test "definition replacement does not replay an ambiguous admitted request" {
            const AmbiguousExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    return error.ConnectionResetByPeer;
                }
            };

            var stamped_executor = AmbiguousExecutor{};
            var stamped_client = MetadataHttpClient.init(std.testing.allocator, stamped_executor.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                stamped_client.replaceTableDefinitionStamped("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), stamped_executor.calls);

            var legacy_executor = AmbiguousExecutor{};
            var legacy_client = MetadataHttpClient.init(std.testing.allocator, legacy_executor.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                legacy_client.replaceTableDefinition("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), legacy_executor.calls);

            const MalformedReceiptExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    return .{ .status = 202, .body = try alloc.dupe(u8, "not-a-receipt") };
                }
            };

            var malformed_executor = MalformedReceiptExecutor{};
            var malformed_client = MetadataHttpClient.init(std.testing.allocator, malformed_executor.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                malformed_client.replaceTableDefinitionStamped("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), malformed_executor.calls);
        }

        test "metadata http client treats missing linearizable snapshot route as unsupported" {
            const LegacyExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    return .{
                        .status = 404,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "not found"),
                    };
                }
            };

            var executor = LegacyExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.UnsupportedOperation,
                client.fetchLinearizableSnapshot("http://127.0.0.1:9000", null),
            );
        }

        test "metadata http client forwards table create and drop to the internal route" {
            const RecordingExecutor = struct {
                expected_method: http_common.Method,
                expected_uri_suffix: []const u8,
                expected_body: ?[]const u8,
                success_status: u16,
                success_body: []const u8 = "",
                expect_service_auth: bool = false,
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    try std.testing.expectEqual(self.expected_method, req.method);
                    try std.testing.expect(std.mem.endsWith(u8, req.uri, self.expected_uri_suffix));
                    if (self.expected_body) |body| {
                        try std.testing.expectEqualStrings(body, req.body);
                    }
                    var service_auth_headers: usize = 0;
                    var routing_headers: usize = 0;
                    for (req.headers) |header| {
                        if (std.ascii.eqlIgnoreCase(header.name, "X-Antfly-Trusted-Principal")) {
                            service_auth_headers += 1;
                            try std.testing.expectEqual(@as(usize, 2), std.mem.count(u8, header.value, "."));
                        }
                        if (std.ascii.eqlIgnoreCase(header.name, routes.Routes.raft_mutation_remaining_ms_header) or
                            std.ascii.eqlIgnoreCase(header.name, routes.Routes.raft_mutation_forwards_remaining_header) or
                            std.ascii.eqlIgnoreCase(header.name, routes.Routes.raft_mutation_campaign_allowed_header))
                        {
                            routing_headers += 1;
                        }
                    }
                    try std.testing.expectEqual(@as(usize, if (self.expect_service_auth) 1 else 0), service_auth_headers);
                    try std.testing.expectEqual(@as(usize, 3), routing_headers);
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    headers[0] = .{
                        .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header),
                        .value = &.{},
                    };
                    errdefer headers[0].deinit(alloc);
                    headers[0].value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed);
                    return .{
                        .status = self.success_status,
                        .headers = headers,
                        .body = try alloc.dupe(u8, self.success_body),
                    };
                }
            };

            var create_exec = RecordingExecutor{
                .expected_method = .POST,
                .expected_uri_suffix = routes.Routes.internal_forwarded_table_mutation,
                .expected_body = "{\"protocol_version\":3,\"kind\":\"create_table\",\"table_name\":\"sales/archive\",\"definition_json\":\"{\\\"num_shards\\\":1}\"}",
                .success_status = 201,
                .expect_service_auth = true,
            };
            var create_client = MetadataHttpClient.init(std.testing.allocator, create_exec.executor());
            _ = create_client.withInternalServiceAuth("cluster-secret", "cluster-a");
            try create_client.createTableForwarded("http://127.0.0.1:9000", "sales/archive", "{\"num_shards\":1}");
            try std.testing.expectEqual(@as(usize, 1), create_exec.attempts);

            var drop_exec = RecordingExecutor{
                .expected_method = .POST,
                .expected_uri_suffix = routes.Routes.internal_forwarded_table_mutation,
                .expected_body = null,
                .success_status = 200,
                .success_body = "{\"table_id\":7,\"expected_transition_generation\":11,\"cleanup\":\"replica_catalog_retirement_v1\"}",
            };
            var drop_client = MetadataHttpClient.init(std.testing.allocator, drop_exec.executor());
            var drop_result = try drop_client.forwardTableDropMutationExact(
                "http://127.0.0.1:9000",
                "sales%2Farchive",
                .{ .remaining_ms = 5_000, .forwards_remaining = 2, .campaign_allowed = true },
            );
            defer drop_result.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(usize, 0), drop_result.group_ids.len);
            try std.testing.expectEqual(@as(usize, 1), drop_exec.attempts);

            const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 5_000, .forwards_remaining = 2, .campaign_allowed = true };
            const creation = topology_protocol.CreateReceipt{ .table_id = 7, .fence = .{ .transition = 11 } };
            drop_exec.expected_body =
                \\{"protocol_version":4,"kind":"drop_table","table_name":"docs","expected_table_id":7,"creation_fence":{"transition":11}}
            ;
            var bound = try drop_client.forwardBoundTableDrop("http://127.0.0.1:9000", creation.dropTarget("docs"), forwarding);
            defer bound.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u64, 11), bound.expected_transition_generation);
            drop_exec.success_body =
                \\{"table_id":7,"expected_transition_generation":12}
            ;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, drop_client.forwardBoundTableDrop("http://127.0.0.1:9000", creation.dropTarget("docs"), forwarding));

            // A scoped catalog revision is checked under the mutation lock,
            // independently of the physical table's transition generation.
            const scoped = topology_protocol.CreateReceipt{ .table_id = 7, .fence = .{ .catalog = 18 } };
            drop_exec.expected_body =
                \\{"protocol_version":4,"kind":"drop_table","table_name":"docs","expected_table_id":7,"creation_fence":{"catalog":18}}
            ;
            var catalog_drop = try drop_client.forwardBoundTableDrop("http://127.0.0.1:9000", scoped.dropTarget("docs"), forwarding);
            defer catalog_drop.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u64, 12), catalog_drop.expected_transition_generation);
            try std.testing.expectEqual(@as(usize, 4), drop_exec.attempts);
        }

        test "metadata http client treats a missing forwarded mutation route as an upgrade gate" {
            const LegacyExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    try std.testing.expect(std.mem.endsWith(
                        u8,
                        req.uri,
                        routes.Routes.internal_forwarded_table_mutation,
                    ));
                    return .{
                        .status = 404,
                        .content_type = try alloc.dupe(u8, "text/plain"),
                        .body = try alloc.dupe(u8, "not found"),
                    };
                }
            };

            var executor = LegacyExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.TableTopologyProtocolUpgradeRequired,
                client.forwardTableMutation(
                    "http://127.0.0.1:9000",
                    .create_table,
                    "docs",
                    "{\"num_shards\":1}",
                    .{ .remaining_ms = 5_000, .forwards_remaining = 1, .campaign_allowed = false },
                ),
            );
            try std.testing.expectEqual(@as(usize, 1), executor.attempts);
        }

        test "metadata http client takes one exact table ID from a committed create reply" {
            const Executor = struct {
                receipt: ?[]const u8,
                duplicate: bool = false,
                attempts: usize = 0,

                fn execute(ptr: *anyopaque, a: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    const reply = @import("../api/http_route_helpers.zig").textResponseWithHeaders;
                    const id = self.receipt orelse return reply(a, 201, "created", &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_committed },
                    });
                    if (self.duplicate) return reply(a, 201, "created", &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_committed },
                        .{ .name = routes.Routes.table_creation_receipt_header, .value = id },
                        .{ .name = "x-antfly-table-creation-receipt", .value = "v1:42:1" },
                    });
                    return reply(a, 201, "created", &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_committed },
                        .{ .name = routes.Routes.table_creation_receipt_header, .value = id },
                    });
                }
            };
            const uri = "http://metadata.test";
            const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 5_000, .forwards_remaining = 2, .campaign_allowed = true };
            var executor: Executor = .{ .receipt = null };
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
            try std.testing.expectEqual(null, try client.forwardTableCreateWithReceipt(uri, "docs", "{}", forwarding));
            executor.receipt = "v1:18446744073709551615:7";
            const created = (try client.forwardTableCreateWithReceipt(uri, "docs", "{}", forwarding)).?;
            try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), created.table_id);
            try std.testing.expectEqual(@as(u64, 7), created.fence.transition);
            const invalid = [_][]const u8{ "", "v1:0:4", "v1:-1:7", "v1:1_2:7", "v1:18446744073709551616:7", "v1:41,42:7", "v2:41:7", "v1:41:0", "v1:41", "v1:41:7:8" };
            for (invalid) |bad| {
                executor.receipt = bad;
                try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardTableCreateWithReceipt(uri, "docs", "{}", forwarding));
            }
            executor.receipt = "v1:41:7";
            executor.duplicate = true;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardTableCreateWithReceipt(uri, "docs", "{}", forwarding));
            try std.testing.expectEqual(@as(usize, invalid.len + 3), executor.attempts);
        }

        test "metadata http client rejects invalid forwarded table names before I/O" {
            const CountingExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    return error.TestUnexpectedResult;
                }
            };

            var counting = CountingExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, counting.executor());
            const too_long: [tables_api.max_table_name_bytes + 1]u8 = @splat('a');
            try std.testing.expectError(
                error.InvalidTableName,
                client.createTableForwarded("http://127.0.0.1:9000", &too_long, "{}"),
            );
            try std.testing.expectEqual(@as(usize, 0), counting.attempts);
        }

        test "metadata http client surfaces typed rejection for forwarded table mutations only with non-admission proof" {
            const RejectingExecutor = struct {
                header_name: []const u8,
                header_value: []const u8,
                outcome_value: []const u8,
                status: u16 = 503,
                response_body: []const u8 = "metadata authority unavailable",
                attempts: usize = 0,

                fn ownedHeader(
                    alloc: std.mem.Allocator,
                    name: []const u8,
                    value: []const u8,
                ) !http_common.Header {
                    const owned_name = try alloc.dupe(u8, name);
                    errdefer alloc.free(owned_name);
                    const owned_value = try alloc.dupe(u8, value);
                    return .{ .name = owned_name, .value = owned_value };
                }

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    const headers = try alloc.alloc(http_common.Header, 3);
                    var initialized: usize = 0;
                    errdefer {
                        for (headers[0..initialized]) |*header| header.deinit(alloc);
                        alloc.free(headers);
                    }
                    headers[initialized] = try ownedHeader(alloc, self.header_name, self.header_value);
                    initialized += 1;
                    headers[initialized] = try ownedHeader(alloc, "Retry-After", "0");
                    initialized += 1;
                    headers[initialized] = try ownedHeader(
                        alloc,
                        routes.Routes.raft_mutation_outcome_header,
                        self.outcome_value,
                    );
                    initialized += 1;
                    const body = try alloc.dupe(u8, self.response_body);
                    return .{ .status = self.status, .headers = headers, .body = body };
                }
            };

            var not_admitted = RejectingExecutor{
                .header_name = http_common.metadata_mutation_not_admitted_header,
                .header_value = http_common.metadata_mutation_not_admitted_value,
                .outcome_value = routes.Routes.raft_mutation_outcome_not_proposed,
            };
            var not_admitted_client = MetadataHttpClient.init(std.testing.allocator, not_admitted.executor());
            try std.testing.expectError(
                error.NotLeader,
                not_admitted_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), not_admitted.attempts);

            var broad_hint = RejectingExecutor{
                .header_name = http_common.metadata_not_leader_header,
                .header_value = http_common.metadata_not_leader_value,
                .outcome_value = routes.Routes.raft_mutation_outcome_unknown,
            };
            var broad_hint_client = MetadataHttpClient.init(std.testing.allocator, broad_hint.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                broad_hint_client.dropTableForwarded("http://127.0.0.1:9000", "docs"),
            );
            try std.testing.expectEqual(@as(usize, 1), broad_hint.attempts);
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                broad_hint_client.dropIndex("http://127.0.0.1:9000", "docs", "dense"),
            );
            try std.testing.expectEqual(@as(usize, 2), broad_hint.attempts);

            var upgrade_gate = RejectingExecutor{
                .header_name = "Retry-After",
                .header_value = "1",
                .outcome_value = routes.Routes.raft_mutation_outcome_not_proposed,
                .status = 426,
            };
            var upgrade_client = MetadataHttpClient.init(std.testing.allocator, upgrade_gate.executor());
            try std.testing.expectError(
                error.TableTopologyProtocolUpgradeRequired,
                upgrade_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), upgrade_gate.attempts);

            // Even identical duplicate outcomes are ambiguous. A typed 413
            // requires exactly one authoritative non-admission outcome.
            var duplicate_outcome = RejectingExecutor{
                .header_name = routes.Routes.raft_mutation_outcome_header,
                .header_value = routes.Routes.raft_mutation_outcome_not_proposed,
                .outcome_value = routes.Routes.raft_mutation_outcome_not_proposed,
                .status = 413,
            };
            var duplicate_client = MetadataHttpClient.init(std.testing.allocator, duplicate_outcome.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                duplicate_client.dropTableForwarded("http://127.0.0.1:9000", "docs"),
            );
            try std.testing.expectEqual(@as(usize, 1), duplicate_outcome.attempts);
            var topology_too_large = RejectingExecutor{
                .header_name = http_common.metadata_mutation_not_admitted_header,
                .header_value = http_common.metadata_mutation_not_admitted_value,
                .outcome_value = routes.Routes.raft_mutation_outcome_not_proposed,
                .status = 413,
            };
            var topology_too_large_client = MetadataHttpClient.init(
                std.testing.allocator,
                topology_too_large.executor(),
            );
            try std.testing.expectError(
                error.MetadataTopologyCommandTooLarge,
                topology_too_large_client.dropTableForwarded("http://127.0.0.1:9000", "docs"),
            );
            try std.testing.expectEqual(@as(usize, 1), topology_too_large.attempts);
            for ([_][]const u8{ routes.Routes.raft_mutation_outcome_not_proposed, routes.Routes.raft_mutation_outcome_unknown, routes.Routes.raft_mutation_outcome_committed }) |outcome| {
                var conflict = RejectingExecutor{
                    .header_name = "Retry-After",
                    .header_value = "0",
                    .outcome_value = outcome,
                    .status = 409,
                    .response_body = "ResolverCurationConflict",
                };
                var conflict_client = MetadataHttpClient.init(std.testing.allocator, conflict.executor());
                try std.testing.expectError(
                    if (std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed)) error.ResolverCurationConflict else error.MetadataMutationOutcomeUnknown,
                    conflict_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
                );
                try std.testing.expectEqual(@as(usize, 1), conflict.attempts);
            }
            // The new proof is distinct from non-admission. Incompatible status or
            // unknown outcomes must not authorize a replay, including a success code.
            for ([_]u16{ 200, 409, 500, 503 }) |status| {
                var superseded = RejectingExecutor{
                    .header_name = "Retry-After",
                    .header_value = "1",
                    .outcome_value = routes.Routes.raft_mutation_outcome_not_applied,
                    .status = status,
                };
                var superseded_client = MetadataHttpClient.init(std.testing.allocator, superseded.executor());
                try std.testing.expectError(
                    if (status == 503) error.MetadataMutationNotApplied else error.MetadataMutationOutcomeUnknown,
                    superseded_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
                );
                try std.testing.expectEqual(@as(usize, 1), superseded.attempts);

                if (status != 200) {
                    const expected = switch (status) {
                        409 => error.TableTransitionActive,
                        503 => error.MetadataMutationNotApplied,
                        else => error.MetadataMutationOutcomeUnknown,
                    };
                    try std.testing.expectError(expected, superseded_client.createIndex("http://127.0.0.1:9000", "docs", "dense", "{}"));
                    try std.testing.expectError(expected, superseded_client.dropIndex("http://127.0.0.1:9000", "docs", "dense"));
                    try std.testing.expectEqual(@as(usize, 3), superseded.attempts);
                }
            }
        }

        test "metadata http client preserves transport ambiguity for forwarded table mutations" {
            const DroppingExecutor = struct {
                attempts: usize = 0,
                not_sent: bool = false,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    if (request.delivery_tracker) |delivery| {
                        if (self.not_sent) delivery.markNotSent() else delivery.markMayHaveBeenSent();
                    }
                    return error.ConnectionResetByPeer;
                }
            };

            var dropping = DroppingExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, dropping.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), dropping.attempts);
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                client.dropIndex("http://127.0.0.1:9000", "docs", "dense"),
            );
            try std.testing.expectEqual(@as(usize, 2), dropping.attempts);
            dropping.not_sent = true;
            try std.testing.expectError(
                error.RaftMutationRequestNotSent,
                client.createIndex("http://127.0.0.1:9000", "docs", "dense", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 3), dropping.attempts);
        }

        test "metadata http client classifies a provably unsent table mutation" {
            const UnsentExecutor = struct {
                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(_: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    req.delivery_tracker.?.markNotSent();
                    return error.ConnectionResetByPeer;
                }
            };

            var executor = UnsentExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try std.testing.expectError(
                error.RaftMutationRequestNotSent,
                client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
        }

        test "metadata http client preserves extension ownership across forwarding" {
            const DropRejectionExecutor = struct {
                outcome: []const u8,
                reason: []const u8,

                fn ownedHeader(alloc: std.mem.Allocator, name: []const u8, value: []const u8) !http_common.Header {
                    const owned_name = try alloc.dupe(u8, name);
                    errdefer alloc.free(owned_name);
                    return .{
                        .name = owned_name,
                        .value = try alloc.dupe(u8, value),
                    };
                }

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    const headers = try alloc.alloc(std.meta.Elem(@TypeOf(@as(http_common.HttpResponse, undefined).headers)), 2);
                    var initialized: usize = 0;
                    errdefer {
                        for (headers[0..initialized]) |*header| header.deinit(alloc);
                        alloc.free(headers);
                    }
                    headers[initialized] = try ownedHeader(
                        alloc,
                        routes.Routes.raft_mutation_outcome_header,
                        self.outcome,
                    );
                    initialized += 1;
                    headers[initialized] = try ownedHeader(
                        alloc,
                        routes.Routes.table_mutation_error_header,
                        self.reason,
                    );
                    initialized += 1;
                    return .{ .status = 409, .headers = headers };
                }
            };

            for ([_][]const u8{
                routes.Routes.raft_mutation_outcome_not_proposed,
                routes.Routes.raft_mutation_outcome_unknown,
            }) |outcome| {
                inline for (.{ routes.Routes.table_mutation_error_extension_owned, routes.Routes.table_mutation_error_constraint_retirement }, .{ error.ExtensionOwnedObject, error.ConstraintRetirementRequired }) |reason, rejection| {
                    var executor = DropRejectionExecutor{ .outcome = outcome, .reason = reason };
                    var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
                    // A domain error cannot override an ambiguous admission result.
                    try std.testing.expectError(
                        if (std.mem.eql(u8, outcome, routes.Routes.raft_mutation_outcome_not_proposed))
                            rejection
                        else
                            error.MetadataMutationOutcomeUnknown,
                        client.dropTableForwarded("http://127.0.0.1:9000", "memories"),
                    );
                }
            }
        }

        test "metadata http client preserves unrecognized server outcomes for forwarded table mutations" {
            const StatusExecutor = struct {
                status: u16,
                protocol_marker: bool = false,
                conflicting_marker: bool = false,
                not_proposed: bool = false,
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    if (self.conflicting_marker) return @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, self.status, "", &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_not_proposed },
                        .{ .name = "x-antfly-raft-mutation-outcome", .value = routes.Routes.raft_mutation_outcome_unknown },
                    });
                    if (self.not_proposed) return @import("../api/http_route_helpers.zig").textResponseWithHeaders(alloc, self.status, "", &.{
                        .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_not_proposed },
                    });
                    if (self.protocol_marker) {
                        const headers = try alloc.alloc(http_common.Header, 1);
                        errdefer alloc.free(headers);
                        headers[0] = .{
                            .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header),
                            .value = &.{},
                        };
                        errdefer headers[0].deinit(alloc);
                        headers[0].value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed);
                        return .{ .status = self.status, .headers = headers };
                    }
                    return .{ .status = self.status };
                }
            };

            for ([_]StatusExecutor{
                .{ .status = 426, .not_proposed = true },
                .{ .status = 426 },
                .{ .status = 426, .protocol_marker = true },
                .{ .status = 426, .conflicting_marker = true },
            }) |fixture| {
                var server = fixture;
                var direct = MetadataHttpClient.init(std.testing.allocator, server.executor());
                try std.testing.expectError(if (fixture.not_proposed) error.TableTopologyProtocolUpgradeRequired else error.MetadataMutationOutcomeUnknown, direct.createTable("http://127.0.0.1:9000", "docs", "{}"));
                try std.testing.expectEqual(1, server.attempts);
            }
            var server_error = StatusExecutor{ .status = 500, .protocol_marker = true };
            var create_client = MetadataHttpClient.init(std.testing.allocator, server_error.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                create_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), server_error.attempts);

            // An old metadata leader does not stamp the mutation protocol marker. Its
            // headerless 404 is a definitive route-version gate, not table absence or
            // an ambiguous admitted mutation outcome.
            var old_leader = StatusExecutor{ .status = 404 };
            var drop_client = MetadataHttpClient.init(std.testing.allocator, old_leader.executor());
            try std.testing.expectError(
                error.TableTopologyProtocolUpgradeRequired,
                drop_client.dropTableForwarded("http://127.0.0.1:9000", "docs"),
            );
            try std.testing.expectEqual(@as(usize, 1), old_leader.attempts);

            var headerless_create_success = StatusExecutor{ .status = 201 };
            var headerless_create_client = MetadataHttpClient.init(
                std.testing.allocator,
                headerless_create_success.executor(),
            );
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                headerless_create_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), headerless_create_success.attempts);

            var headerless_drop_success = StatusExecutor{ .status = 204 };
            var headerless_drop_client = MetadataHttpClient.init(
                std.testing.allocator,
                headerless_drop_success.executor(),
            );
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                headerless_drop_client.dropTableForwarded("http://127.0.0.1:9000", "docs"),
            );
            try std.testing.expectEqual(@as(usize, 1), headerless_drop_success.attempts);

            var conflicting = StatusExecutor{ .status = 503, .conflicting_marker = true };
            var conflicting_client = MetadataHttpClient.init(std.testing.allocator, conflicting.executor());
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, conflicting_client.dropTableForwarded("http://127.0.0.1:9000", "docs"));
            try std.testing.expectEqual(@as(usize, 1), conflicting.attempts);

            var wrong_marked_success = StatusExecutor{ .status = 200, .protocol_marker = true };
            var wrong_marked_client = MetadataHttpClient.init(
                std.testing.allocator,
                wrong_marked_success.executor(),
            );
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                wrong_marked_client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), wrong_marked_success.attempts);
        }

        test "metadata http client does not replay unmarked table mutation rejection proof" {
            const UnmarkedRejectingExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{ .ptr = self, .vtable = &.{ .execute = execute } };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.attempts += 1;
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    headers[0] = .{
                        .name = try alloc.dupe(u8, http_common.metadata_mutation_not_admitted_header),
                        .value = &.{},
                    };
                    errdefer headers[0].deinit(alloc);
                    headers[0].value = try alloc.dupe(u8, http_common.metadata_mutation_not_admitted_value);
                    return .{ .status = 503, .headers = headers };
                }
            };

            var unmarked = UnmarkedRejectingExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, unmarked.executor());
            try std.testing.expectError(
                error.MetadataMutationOutcomeUnknown,
                client.createTableForwarded("http://127.0.0.1:9000", "docs", "{}"),
            );
            try std.testing.expectEqual(@as(usize, 1), unmarked.attempts);
        }

        test "metadata http client retries transient connection close on fetch status" {
            const FlakyExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .execute = execute,
                        },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expectEqual(@as(?u32, default_request_timeout_ms), req.timeout_ms);
                    self.attempts += 1;
                    if (self.attempts == 1) return error.HttpConnectionClosing;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":77,"metrics":{"rounds":0,"repairs":0,"rebalances":0,"splits":0,"merges":0},"projected_tables":0,"projected_ranges":0,"projected_placement_intents":0,"projected_split_transitions":0,"projected_merge_transitions":0,"projected_split_observations":0,"projected_merge_observations":0,"projected_schema_progress":0,"projected_restore_progress":0,"projected_snapshot_bootstrap_intents":0,"projected_backup_restore_bootstrap_intents":0,"projected_shuffle_join_leases":0,"projected_replication_source_statuses":0}
                        ),
                    };
                }
            };

            var flaky = FlakyExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, flaky.executor());
            const status = try client.fetchStatus("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(u64, 77), status.metadata_group_id);
            try std.testing.expectEqual(@as(usize, 2), flaky.attempts);
        }

        test "metadata http client retries bounded timeout on fetch status" {
            const TimeoutExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    try std.testing.expectEqual(@as(?u32, default_request_timeout_ms), req.timeout_ms);
                    self.attempts += 1;
                    if (self.attempts == 1) return error.Timeout;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":88,"metrics":{"rounds":0,"repairs":0,"rebalances":0,"splits":0,"merges":0},"projected_tables":0,"projected_ranges":0,"projected_placement_intents":0,"projected_split_transitions":0,"projected_merge_transitions":0,"projected_split_observations":0,"projected_merge_observations":0,"projected_schema_progress":0,"projected_restore_progress":0,"projected_snapshot_bootstrap_intents":0,"projected_backup_restore_bootstrap_intents":0,"projected_shuffle_join_leases":0,"projected_replication_source_statuses":0}
                        ),
                    };
                }
            };

            var timeout_executor = TimeoutExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, timeout_executor.executor());
            const status = try client.fetchStatus("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(u64, 88), status.metadata_group_id);
            try std.testing.expectEqual(@as(u16, 0), status.reallocation_barrier_protocol_version);
            try std.testing.expectEqual(@as(u16, 0), status.runtime_status_record_version);
            try std.testing.expectEqual(@as(usize, 2), timeout_executor.attempts);
        }

        test "metadata http client shares deadline and cancellation across retries" {
            const BudgetExecutor = struct {
                attempts: usize = 0,
                prior_timeout_ms: u32 = std.math.maxInt(u32),

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(req.cancellation != null);
                    const timeout_ms = req.timeout_ms.?;
                    try std.testing.expect(timeout_ms > 0 and timeout_ms <= 250);
                    try std.testing.expect(timeout_ms <= self.prior_timeout_ms);
                    self.prior_timeout_ms = timeout_ms;
                    self.attempts += 1;
                    if (self.attempts == 1) return error.HttpConnectionClosing;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":4}
                        ),
                    };
                }
            };

            var cancellation = http_common.RequestCancellation{};
            var executor = BudgetExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            const head = try client.fetchHeadWithBudget("http://127.0.0.1:9000", .{
                .deadline_ns = platform_time.monotonicNs() + 250 * std.time.ns_per_ms,
                .cancellation = &cancellation,
            });
            try std.testing.expectEqual(@as(u64, 91), head.metadata_group_id);
            try std.testing.expectEqual(@as(usize, 2), executor.attempts);

            cancellation.cancel();
            try std.testing.expectError(error.Cancelled, client.fetchHeadWithBudget("http://127.0.0.1:9000", .{
                .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s,
                .cancellation = &cancellation,
            }));
            try std.testing.expectEqual(@as(usize, 2), executor.attempts);

            var active_cancellation = http_common.RequestCancellation{};
            try std.testing.expectError(error.Timeout, client.fetchHeadWithBudget("http://127.0.0.1:9000", .{
                .deadline_ns = platform_time.monotonicNs(),
                .cancellation = &active_cancellation,
            }));
            try std.testing.expectEqual(@as(usize, 2), executor.attempts);
        }

        test "metadata http client shares deadline and cancellation across retries on truncated reads only" {
            const Reader = struct {
                calls: usize = 0,
                answer: bool = false,
                cancel: ?*http_common.RequestCancellation = null,
                remaining: u32 = std.math.maxInt(u32),

                fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    if (request.delivery_tracker) |delivery| delivery.markMayHaveBeenSent();
                    const remaining = request.timeout_ms orelse return error.MissingDeadline;
                    try std.testing.expect(remaining > 0 and remaining <= self.remaining);
                    self.remaining = remaining;
                    if (self.cancel) |cancel| cancel.cancel();
                    if (!self.answer or self.calls == 1) return error.UpstreamResponseTruncated;
                    try std.testing.expectEqual(.GET, request.method);
                    return .{
                        .status = 200,
                        .content_type = try a.dupe(u8, "application/json"),
                        .body = try a.dupe(u8,
                            \\{"metadata_group_id":91,"metadata_incarnation":"11111111111111111111111111111111","metadata_epoch":4}
                        ),
                    };
                }
            };
            const uri = "http://127.0.0.1:9000";
            var control = http_common.RequestCancellation{};
            var reader: Reader = .{ .answer = true };
            var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &reader, .vtable = &.{ .execute = Reader.execute } });
            const budget = RequestBudget{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s, .cancellation = &control };
            const head = try client.fetchHeadWithBudget(uri, budget);
            try std.testing.expectEqual(@as(u64, 91), head.metadata_group_id);
            try std.testing.expectEqual(@as(usize, 2), reader.calls);

            reader = .{};
            try std.testing.expectError(error.UpstreamResponseTruncated, client.fetchMutationTopologyWithBudget(uri, budget));
            try std.testing.expectEqual(max_transport_retries + 1, reader.calls);
            reader = .{};
            try std.testing.expectError(error.UpstreamResponseTruncated, client.executeWithRetryBudget(.{ .method = .POST, .uri = uri, .body = "{}", .timeout_ms = 1000 }, budget));
            try std.testing.expectEqual(@as(usize, 1), reader.calls);
            reader = .{};
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.createTableForwarded(uri, "docs", "{}"));
            try std.testing.expectEqual(@as(usize, 1), reader.calls);
            reader = .{ .cancel = &control };
            try std.testing.expectError(error.Cancelled, client.fetchHeadWithBudget(uri, budget));
            try std.testing.expectEqual(@as(usize, 1), reader.calls);
        }

        test "metadata http client retries explicit metadata not leader response" {
            const NotLeaderExecutor = struct {
                attempts: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn notLeaderResponse(alloc: std.mem.Allocator) !http_common.HttpResponse {
                    const headers = try alloc.alloc(http_common.Header, 1);
                    var initialized_headers: usize = 0;
                    errdefer {
                        for (headers[0..initialized_headers]) |*header| header.deinit(alloc);
                        alloc.free(headers);
                    }
                    var header_name: ?[]u8 = try alloc.dupe(u8, http_common.metadata_not_leader_header);
                    errdefer if (header_name) |value| alloc.free(value);
                    var header_value: ?[]u8 = try alloc.dupe(u8, http_common.metadata_not_leader_value);
                    errdefer if (header_value) |value| alloc.free(value);
                    headers[0] = .{
                        .name = header_name.?,
                        .value = header_value.?,
                    };
                    header_name = null;
                    header_value = null;
                    initialized_headers += 1;
                    const body = try alloc.dupe(u8, "metadata leader unavailable");
                    errdefer alloc.free(body);
                    return .{
                        .status = 503,
                        .headers = headers,
                        .body = body,
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    self.attempts += 1;
                    if (self.attempts <= 2) return try notLeaderResponse(alloc);
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8,
                            \\{"metadata_group_id":88,"metrics":{"rounds":0,"repairs":0,"rebalances":0,"splits":0,"merges":0},"projected_tables":0,"projected_ranges":0,"projected_placement_intents":0,"projected_split_transitions":0,"projected_merge_transitions":0,"projected_split_observations":0,"projected_merge_observations":0,"projected_schema_progress":0,"projected_restore_progress":0,"projected_snapshot_bootstrap_intents":0,"projected_backup_restore_bootstrap_intents":0,"projected_shuffle_join_leases":0,"projected_replication_source_statuses":0}
                        ),
                    };
                }
            };

            var executor = NotLeaderExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            const status = try client.fetchStatus("http://127.0.0.1:9000");
            try std.testing.expectEqual(@as(u64, 88), status.metadata_group_id);
            try std.testing.expectEqual(@as(usize, 3), executor.attempts);
        }

        test "metadata http client preserves split merge doc identity conflicts" {
            const ConflictExecutor = struct {
                split_calls: usize = 0,
                merge_calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(http_common.Method.POST, req.method);
                    if (std.mem.endsWith(u8, req.uri, "/internal/v1/tables/docs/split")) {
                        self.split_calls += 1;
                    } else if (std.mem.endsWith(u8, req.uri, "/internal/v1/tables/docs/merge")) {
                        self.merge_calls += 1;
                    } else {
                        return error.TestUnexpectedResult;
                    }
                    return .{
                        .status = 409,
                        .body = try alloc.dupe(u8, "doc identity namespace mismatch"),
                    };
                }
            };

            var executor = ConflictExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());

            try std.testing.expectError(
                error.DocIdentityNamespaceMismatch,
                client.requestTableSplit("http://127.0.0.1:9000", "docs", "{\"split_key\":\"doc:m\"}"),
            );
            try std.testing.expectError(
                error.DocIdentityNamespaceMismatch,
                client.requestTableMerge("http://127.0.0.1:9000", "docs", "{\"donor_group_id\":11,\"receiver_group_id\":10}"),
            );
            try std.testing.expectEqual(@as(usize, 1), executor.split_calls);
            try std.testing.expectEqual(@as(usize, 1), executor.merge_calls);
        }

        test "metadata http client preserves typed extension lifecycle conflicts" {
            var headers = [_]http_common.Header{.{
                .name = @constCast(routes.Routes.extension_lifecycle_error_header),
                .value = @constCast(routes.Routes.extension_lifecycle_error_conflict),
            }};
            const response = http_common.HttpResponse{
                .status = 409,
                .headers = headers[0..],
            };
            try std.testing.expectError(
                error.ExtensionLifecycleConflict,
                MetadataHttpClient.mapResponseStatus(
                    response,
                    error.InvalidExtensionLifecycleRequest,
                    error.ExtensionNotInstalled,
                    error.ExtensionAlreadyInstalled,
                ),
            );
        }

        test "metadata http client preserves artifact dependency conflicts" {
            var headers = [_]http_common.Header{.{
                .name = @constCast(routes.Routes.table_mutation_error_header),
                .value = @constCast(routes.Routes.table_mutation_error_artifact_dependency),
            }};
            const response = http_common.HttpResponse{
                .status = 409,
                .headers = headers[0..],
            };
            try std.testing.expectError(
                error.InvalidEnrichmentConfig,
                MetadataHttpClient.mapResponseStatus(
                    response,
                    null,
                    error.IndexNotFound,
                    error.TableTransitionActive,
                ),
            );
        }

        test "metadata http client percent-encodes artifact enrichment path components" {
            const EncodingExecutor = struct {
                calls: usize = 0,

                fn executor(self: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = self,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.calls += 1;
                    switch (self.calls) {
                        1 => {
                            try std.testing.expectEqual(http_common.Method.PUT, req.method);
                            try std.testing.expectEqualStrings("http://127.0.0.1:9000/internal/v1/tables/docs%20table/enrichments/document%20chunks%2Fv2", req.uri);
                            try std.testing.expectEqualStrings("{\"kind\":\"chunk\"}", req.body);
                            return .{ .status = 202 };
                        },
                        2 => {
                            try std.testing.expectEqual(http_common.Method.DELETE, req.method);
                            try std.testing.expectEqualStrings("http://127.0.0.1:9000/internal/v1/tables/docs%20table/enrichments/document%20chunks%2Fv2", req.uri);
                            return .{ .status = 204 };
                        },
                        else => return error.TestUnexpectedResult,
                    }
                }
            };

            var executor = EncodingExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());
            try client.putArtifactEnrichment("http://127.0.0.1:9000", "docs table", "document chunks/v2", "{\"kind\":\"chunk\"}");
            try client.deleteArtifactEnrichment("http://127.0.0.1:9000", "docs table", "document chunks/v2");
            try std.testing.expectEqual(@as(usize, 2), executor.calls);
        }

        test "metadata http client round-trips server endpoints" {
            const httpx = @import("httpx");
            const metadata_http_server = @import("http_server.zig");
            const std_http_executor = @import("../raft/transport/std_http_executor.zig");

            const FakeSource = struct {
                reallocate_count: usize = 0,
                split_count: usize = 0,
                merge_count: usize = 0,
                create_count: usize = 0,
                drop_count: usize = 0,
                update_schema_count: usize = 0,
                create_index_count: usize = 0,
                drop_index_count: usize = 0,
                put_artifact_enrichment_count: usize = 0,
                delete_artifact_enrichment_count: usize = 0,
                upsert_node_count: usize = 0,
                upsert_store_count: usize = 0,
                report_store_status_count: usize = 0,
                referenced_report_count: usize = 0,
                forwarded_create_deadline_seen: bool = false,
                forwarded_drop_deadline_seen: bool = false,

                const tables = [_]metadata_table_manager.TableRecord{
                    .{ .table_id = 1, .name = "docs", .placement_role = "data" },
                };
                const ranges = [_]metadata_table_manager.RangeRecord{
                    .{ .group_id = 10, .table_id = 1, .start_key = "doc:a", .end_key = "doc:m" },
                    .{ .group_id = 11, .table_id = 1, .start_key = "doc:m", .end_key = "doc:z" },
                };
                const placement_peer_ids = [_]u64{2};
                const placements = [_]raft_reconciler.PlacementIntent{
                    .{ .record = .{ .group_id = 10, .replica_id = 1, .local_node_id = 1, .bootstrap_mode = .persisted }, .peer_node_ids = placement_peer_ids[0..] },
                };
                const split_transitions = [_]metadata_transition_state.SplitTransitionRecord{
                    .{ .transition_id = 9001, .attempt_epoch = 1, .source_group_id = 10, .destination_group_id = 12, .phase = .bootstrap_peer },
                };
                const merge_transitions = [_]metadata_transition_state.MergeTransitionRecord{
                    .{ .transition_id = 9010, .donor_group_id = 11, .receiver_group_id = 10, .phase = .prepare },
                };
                const replication_source_statuses = [_]metadata_table_manager.ReplicationSourceStatusRecord{
                    .{
                        .table_id = 1,
                        .source_ordinal = 0,
                        .source_kind = "postgres",
                        .external_table = "users",
                        .cutover_mode = "slot_resumed",
                        .slot_name = "slot_old",
                        .publication_name = "pub_old",
                        .phase = "streaming",
                        .checkpoint = "lsn:0/10",
                    },
                };
                const replication_source_action_hints = [_]metadata_api.ReplicationSourceActionHint{
                    .{
                        .table_id = 1,
                        .table_name = @constCast("docs"),
                        .source_ordinal = 0,
                        .action = "reseed_exact_cutover",
                        .reason = "existing_slot_non_exact_cutover",
                        .reseed_exact_cutover_path = @constCast("/internal/v1/tables/docs/replication-sources/0/reseed-exact-cutover"),
                    },
                };
                const merged_group_statuses = [_]metadata_reconciler.MergedGroupStatus{
                    .{
                        .group_id = 10,
                        .doc_identity = .{
                            .namespace_table_id = 1,
                            .namespace_shard_id = 10,
                            .namespace_range_id = 10,
                            .allocated_ordinals = 1,
                            .complete = true,
                        },
                    },
                    .{
                        .group_id = 11,
                        .doc_identity = .{
                            .namespace_table_id = 1,
                            .namespace_shard_id = 10,
                            .namespace_range_id = 10,
                            .allocated_ordinals = 1,
                            .complete = true,
                        },
                    },
                };

                fn iface(self: *@This()) metadata_http_server.AdminSource {
                    return .{
                        .ptr = self,
                        .vtable = &.{
                            .status = status,
                            .admin_snapshot = adminSnapshot,
                            .free_admin_snapshot = freeAdminSnapshot,
                            .routing_snapshot = routingSnapshot,
                            .free_routing_snapshot = freeRoutingSnapshot,
                            .create_table = createTable,
                            .create_table_with_context = createTableWithContext,
                            .drop_table = dropTable,
                            .drop_table_with_context = dropTableWithContext,
                            .update_schema = updateSchema,
                            .create_index = createIndex,
                            .drop_index = dropIndex,
                            .put_artifact_enrichment = putArtifactEnrichment,
                            .delete_artifact_enrichment = deleteArtifactEnrichment,
                            .upsert_node = upsertNode,
                            .upsert_store = upsertStore,
                            .report_store_status = reportStoreStatus,
                            .trigger_reallocate = triggerReallocate,
                            .request_split = requestSplit,
                            .request_merge = requestMerge,
                        },
                    };
                }

                fn status(_: *anyopaque) !metadata_api.MetadataStatus {
                    return .{
                        .metadata_group_id = 77,
                        .metrics = .{},
                        .projected_tables = 1,
                        .projected_ranges = 2,
                        .projected_placement_intents = 1,
                        .projected_split_transitions = 1,
                        .projected_merge_transitions = 1,
                    };
                }

                fn adminSnapshot(_: *anyopaque) !metadata_api.AdminSnapshot {
                    return .{
                        .status = .{
                            .metadata_group_id = 77,
                            .metrics = .{},
                            .projected_tables = 1,
                        },
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                        .stores = @constCast((&[_]metadata_table_manager.StoreRecord{})[0..]),
                        .placement_intents = @constCast(placements[0..]),
                        .split_transitions = @constCast(split_transitions[0..]),
                        .merge_transitions = @constCast(merge_transitions[0..]),
                        .replication_source_statuses = @constCast(replication_source_statuses[0..]),
                        .replication_source_action_hints = @constCast(replication_source_action_hints[0..]),
                        .merged_group_statuses = @constCast(merged_group_statuses[0..]),
                    };
                }

                fn freeAdminSnapshot(_: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
                    snapshot.* = undefined;
                }

                fn routingSnapshot(_: *anyopaque, _: ?u64) !metadata_api.CatalogRoutingSnapshot {
                    return .{
                        .tables = @constCast(tables[0..]),
                        .ranges = @constCast(ranges[0..]),
                    };
                }

                fn freeRoutingSnapshot(_: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
                    snapshot.* = undefined;
                }

                fn triggerReallocate(ptr: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.reallocate_count += 1;
                }

                pub fn createTable(ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: @import("../api/tables.zig").CreateTableRequest) !void {
                    _ = alloc;
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("docs table", req.description.?);
                    self.create_count += 1;
                }

                fn createTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("antfly_local_sources").api_operation.RequestContext, table_name: []const u8, req: @import("../api/tables.zig").CreateTableRequest) !?topology_protocol.CreateReceipt {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (request.deadline_ns != null) self.forwarded_create_deadline_seen = true;
                    try createTable(ptr, alloc, table_name, req);
                    return .{ .table_id = 41, .fence = .{ .transition = 3 } };
                }

                pub fn dropTable(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    self.drop_count += 1;
                }

                fn dropTableWithContext(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("antfly_local_sources").api_operation.RequestContext, table_name: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (request.deadline_ns != null) self.forwarded_drop_deadline_seen = true;
                    try dropTable(ptr, alloc, table_name);
                }

                pub fn updateSchema(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("{\"kind\":\"demo\"}", schema_json);
                    self.update_schema_count += 1;
                }

                pub fn createIndex(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("embed_idx", index_name);
                    try std.testing.expectEqualStrings("{\"type\":\"managed_embeddings\"}", index_json);
                    self.create_index_count += 1;
                }

                pub fn dropIndex(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("embed_idx", index_name);
                    self.drop_index_count += 1;
                }

                pub fn putArtifactEnrichment(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("document chunks/v2", enrichment_name);
                    try std.testing.expectEqualStrings("{\"kind\":\"chunk\"}", enrichment_json);
                    self.put_artifact_enrichment_count += 1;
                }

                pub fn deleteArtifactEnrichment(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("document chunks/v2", enrichment_name);
                    self.delete_artifact_enrichment_count += 1;
                }

                fn upsertNode(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.NodeRecord) !void {
                    defer metadata_table_manager.freeNode(alloc, record);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7), record.node_id);
                    try std.testing.expectEqualStrings("data", record.role);
                    self.upsert_node_count += 1;
                }

                fn upsertStore(ptr: *anyopaque, alloc: std.mem.Allocator, record: metadata_table_manager.StoreRecord) !void {
                    defer metadata_table_manager.freeStore(alloc, record);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7), record.store_id);
                    try std.testing.expectEqual(@as(u64, 7), record.node_id);
                    try std.testing.expectEqualStrings("data", record.role);
                    self.upsert_store_count += 1;
                }

                fn reportStoreStatus(ptr: *anyopaque, alloc: std.mem.Allocator, report: metadata_table_manager.StoreStatusReport) !void {
                    defer alloc.free(report.health_class);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqual(@as(u64, 7), report.store_id);
                    try std.testing.expectEqualStrings("healthy", report.health_class);
                    self.report_store_status_count += 1;
                    if (report.runtime_reference) self.referenced_report_count += 1;
                }

                fn requestSplit(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: metadata_http_server.SplitRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqualStrings("doc:m", req.split_key);
                    self.split_count += 1;
                }

                fn requestMerge(ptr: *anyopaque, _: std.mem.Allocator, table_name: []const u8, req: metadata_http_server.MergeRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("docs", table_name);
                    try std.testing.expectEqual(@as(u64, 11), req.donor_group_id);
                    try std.testing.expectEqual(@as(u64, 10), req.receiver_group_id);
                    self.merge_count += 1;
                }
            };

            var source = FakeSource{};
            var server = metadata_http_server.MetadataHttpServer.init(std.heap.page_allocator, .{}, source.iface());
            var server_io = std.Io.Threaded.init(std.heap.page_allocator, .{});
            defer server_io.deinit();
            var listener = httpx.Server.initWithConfig(std.heap.page_allocator, server_io.io(), .{
                .host = "127.0.0.1",
                .port = 0,
            });
            defer listener.deinit();
            try server.registerRoutes(&listener);
            try listener.bind();
            var listener_thread = try std.testing.io.concurrent(struct {
                fn listen(http_server: *httpx.Server) void {
                    http_server.listen() catch |err| std.debug.panic("metadata httpx test listener failed: {s}", .{@errorName(err)});
                }
            }.listen, .{&listener});
            defer {
                listener.stop();
                listener_thread.await(std.testing.io);
            }

            const address = listener.boundAddress() orelse return error.AddressNotAvailable;
            const base_uri = try std.fmt.allocPrint(std.heap.page_allocator, "http://127.0.0.1:{d}", .{address.ip4.port});
            defer std.heap.page_allocator.free(base_uri);

            var executor = std_http_executor.StdHttpExecutor.init(std.heap.page_allocator, .{});
            defer executor.deinit();
            var client = MetadataHttpClient.init(std.heap.page_allocator, executor.executor());

            const status = try client.fetchStatus(base_uri);
            try std.testing.expectEqual(@as(u64, 77), status.metadata_group_id);

            var snapshot = try client.fetchSnapshot(base_uri);
            defer snapshot.deinit();
            try std.testing.expectEqual(@as(usize, 1), snapshot.value.tables.len);
            try std.testing.expectEqual(@as(usize, 1), snapshot.value.replication_source_statuses.len);
            try std.testing.expectEqualStrings("slot_resumed", snapshot.value.replication_source_statuses[0].cutover_mode);
            try std.testing.expectEqual(@as(usize, 1), snapshot.value.replication_source_action_hints.len);
            try std.testing.expectEqualStrings("reseed_exact_cutover", snapshot.value.replication_source_action_hints[0].action);

            var routing_snapshot = try client.fetchRoutingSnapshotWithBudget(base_uri, null);
            defer routing_snapshot.deinit();
            try std.testing.expectEqual(@as(usize, 1), routing_snapshot.value.tables.len);
            try std.testing.expectEqual(@as(usize, 2), routing_snapshot.value.ranges.len);

            var ranges = try client.listTableRanges(base_uri, 1);
            defer ranges.deinit();
            try std.testing.expectEqual(@as(usize, 2), ranges.value.len);

            var placement = try client.listGroupPlacement(base_uri, 10);
            defer placement.deinit();
            try std.testing.expectEqual(@as(usize, 1), placement.value.len);

            var active = try client.listActiveTransitions(base_uri);
            defer active.deinit();
            try std.testing.expectEqual(@as(usize, 1), active.value.split.len);
            try std.testing.expectEqual(@as(usize, 1), active.value.merge.len);

            try client.triggerReallocate(base_uri);
            try std.testing.expectError(error.UnsupportedOperation, client.restoreExtensions(base_uri, "{}"));
            try std.testing.expectError(error.UnsupportedOperation, client.enableExtension(base_uri, "memoryaf"));
            try client.createTable(base_uri, "docs", "{\"description\":\"docs table\"}");
            const created = (try client.forwardTableCreateWithReceipt(base_uri, "docs", "{\"description\":\"docs table\"}", .{
                .remaining_ms = 5_000,
                .forwards_remaining = 2,
                .campaign_allowed = true,
            })).?;
            try std.testing.expectEqual(@as(u64, 41), created.table_id);
            try std.testing.expectEqual(@as(u64, 3), created.fence.transition);
            try client.updateSchema(base_uri, "docs", "{\"kind\":\"demo\"}");
            try client.createIndex(base_uri, "docs", "embed_idx", "{\"type\":\"managed_embeddings\"}");
            try client.dropIndex(base_uri, "docs", "embed_idx");
            try client.putArtifactEnrichment(base_uri, "docs", "document chunks/v2", "{\"kind\":\"chunk\"}");
            try client.deleteArtifactEnrichment(base_uri, "docs", "document chunks/v2");
            try client.dropTable(base_uri, "docs");
            try client.dropTableForwarded(base_uri, "docs");
            try client.upsertNode(base_uri, "{\"store_id\":7,\"node_id\":7}");
            try std.testing.expect(try client.reportNodeStatusWithReferenceSupport(base_uri, "{\"store_id\":7,\"health_class\":\"healthy\"}"));
            try client.reportNodeHeartbeat(base_uri, "{\"store_id\":7,\"reporter_incarnation\":77,\"status_generation\":1}");
            try std.testing.expectError(error.InvalidStoreStatusRequest, client.reportNodeHeartbeat(base_uri, "{\"store_id\":7}"));
            try client.requestTableSplit(base_uri, "docs", "{\"split_key\":\"doc:m\"}");
            try client.requestTableMerge(base_uri, "docs", "{\"donor_group_id\":11,\"receiver_group_id\":10}");
            try std.testing.expectEqual(@as(usize, 2), source.create_count);
            try std.testing.expectEqual(@as(usize, 2), source.drop_count);
            try std.testing.expect(source.forwarded_create_deadline_seen);
            try std.testing.expect(source.forwarded_drop_deadline_seen);
            try std.testing.expectEqual(@as(usize, 1), source.update_schema_count);
            try std.testing.expectEqual(@as(usize, 1), source.create_index_count);
            try std.testing.expectEqual(@as(usize, 1), source.drop_index_count);
            try std.testing.expectEqual(@as(usize, 1), source.put_artifact_enrichment_count);
            try std.testing.expectEqual(@as(usize, 1), source.delete_artifact_enrichment_count);
            try std.testing.expectEqual(@as(usize, 1), source.upsert_node_count);
            try std.testing.expectEqual(@as(usize, 1), source.upsert_store_count);
            try std.testing.expectEqual(@as(usize, 2), source.report_store_status_count);
            try std.testing.expectEqual(@as(usize, 1), source.referenced_report_count);
            try std.testing.expectEqual(@as(usize, 1), source.reallocate_count);
            try std.testing.expectEqual(@as(usize, 1), source.split_count);
            try std.testing.expectEqual(@as(usize, 1), source.merge_count);
        }

        test "metadata http client round-trips range doc identity fields" {
            const RangeExecutor = struct {
                fn executor(_: *@This()) http_common.RequestExecutor {
                    return .{
                        .ptr = undefined,
                        .vtable = &.{ .execute = execute },
                    };
                }

                fn execute(_: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
                    try std.testing.expectEqual(http_common.Method.GET, req.method);
                    const body =
                        if (std.mem.endsWith(u8, req.uri, routes.Routes.admin_snapshot))
                            \\{"status":{"metadata_group_id":77,"metrics":{"rounds":0,"repairs":0,"rebalances":0,"splits":0,"merges":0}},"tables":[],"ranges":[{"group_id":11,"range_id":1100,"table_id":1,"doc_identity_shard_id":10,"doc_identity_range_id":1000,"start_key":"m","end_key":null}],"stores":[],"placement_intents":[],"split_transitions":[],"merge_transitions":[]}
                        else if (std.mem.endsWith(u8, req.uri, "/metadata/v1/tables/1/ranges"))
                            \\[{"group_id":11,"range_id":1100,"table_id":1,"doc_identity_shard_id":10,"doc_identity_range_id":1000,"start_key":"m","end_key":null}]
                        else
                            return error.TestUnexpectedResult;
                    return .{
                        .status = 200,
                        .content_type = try alloc.dupe(u8, "application/json"),
                        .body = try alloc.dupe(u8, body),
                    };
                }
            };

            var executor = RangeExecutor{};
            var client = MetadataHttpClient.init(std.testing.allocator, executor.executor());

            var snapshot = try client.fetchSnapshot("http://127.0.0.1:9000");
            defer snapshot.deinit();
            try std.testing.expectEqual(@as(usize, 1), snapshot.value.ranges.len);
            try std.testing.expectEqual(@as(u64, 10), snapshot.value.ranges[0].doc_identity_shard_id);
            try std.testing.expectEqual(@as(u64, 1000), snapshot.value.ranges[0].doc_identity_range_id);

            var ranges = try client.listTableRanges("http://127.0.0.1:9000", 1);
            defer ranges.deinit();
            try std.testing.expectEqual(@as(usize, 1), ranges.value.len);
            try std.testing.expectEqual(@as(u64, 10), metadata_table_manager.rangeDocIdentityShardId(ranges.value[0]));
            try std.testing.expectEqual(@as(u64, 1000), metadata_table_manager.rangeDocIdentityRangeId(ranges.value[0]));
        }

        test "metadata http client parses legacy range records without doc identity fields" {
            const alloc = std.testing.allocator;
            var parsed = try parseJson([]metadata_table_manager.RangeRecord, alloc,
                \\[
                \\  {"group_id":42,"range_id":4200,"table_id":7,"start_key":"","end_key":null},
                \\  {"group_id":43,"range_id":4300,"table_id":7,"doc_identity_shard_id":42,"doc_identity_range_id":4200,"start_key":"m","end_key":null}
                \\]
            );
            defer parsed.deinit();

            try std.testing.expectEqual(@as(usize, 2), parsed.value.len);
            try std.testing.expectEqual(@as(u64, 0), parsed.value[0].doc_identity_shard_id);
            try std.testing.expectEqual(@as(u64, 0), parsed.value[0].doc_identity_range_id);
            try std.testing.expectEqual(@as(u64, 42), metadata_table_manager.rangeDocIdentityShardId(parsed.value[0]));
            try std.testing.expectEqual(@as(u64, 4200), metadata_table_manager.rangeDocIdentityRangeId(parsed.value[0]));
            try std.testing.expectEqual(@as(u64, 42), metadata_table_manager.rangeDocIdentityShardId(parsed.value[1]));
            try std.testing.expectEqual(@as(u64, 4200), metadata_table_manager.rangeDocIdentityRangeId(parsed.value[1]));
        }

        test "metadata http client status role survives response and parser release" {
            const Response = struct {
                storage: [512]u8 = undefined,
                owner: std.heap.FixedBufferAllocator = undefined,
                role_json: []const u8,

                fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.owner = std.heap.FixedBufferAllocator.init(&self.storage);
                    return .{
                        .status = 200,
                        .owner_allocator = self.owner.allocator(),
                        .body = try std.fmt.allocPrint(
                            self.owner.allocator(),
                            "{{\"metadata_group_id\":77,\"metadata_raft_role\":{s},\"metrics\":{{}}}}",
                            .{self.role_json},
                        ),
                    };
                }
            };
            const cases = [_]struct { json: []const u8, expected: []const u8 }{
                .{ .json = "\"leader\"", .expected = "leader" },
                .{ .json = "\"follower\"", .expected = "follower" },
                .{ .json = "\"le\\u0061der\"", .expected = "leader" },
                .{ .json = "\"future_role\"", .expected = "unknown" },
            };
            for (cases) |case| {
                var response = Response{ .role_json = case.json };
                var client = MetadataHttpClient.init(std.testing.allocator, .{
                    .ptr = &response,
                    .vtable = &.{ .execute = Response.execute },
                });
                const status = try client.fetchStatus("http://metadata.test");
                try std.testing.expectEqual(@as(usize, 0), response.owner.end_index);
                @memset(&response.storage, '#');
                try std.testing.expectEqualStrings(case.expected, status.metadata_raft_role);
                try std.testing.expectEqual(@as(u64, 77), status.metadata_group_id);
            }
        }
    };
    return Suite;
}
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}

test "public execution routing budgets shrink before privacy binding retries" {
    const Clock = @import("vopr").vopr_io.VoprIo;
    const Mode = enum { transport, not_leader, cancel, expire };
    const Executor = struct {
        clock: *Clock,
        mode: Mode,
        signal: http_common.RequestCancellation = .{},
        calls: usize = 0,

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(http_common.Method.POST, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_privacy_policy_binding));
            try std.testing.expectEqualStrings("{\"table_name\":\"docs\"}", req.body);
            try std.testing.expect(req.cancellation == &self.signal);
            const expected: u32 = if (self.calls == 1) 1501 else 751;
            try std.testing.expectEqual(expected, req.timeout_ms.?);
            const header = req.header(routes.routing_remaining_ms_header) orelse return error.TestExpectedDeadline;
            try std.testing.expectEqual(expected, try std.fmt.parseUnsigned(u32, header, 10));
            if (self.calls > 1) return .{ .status = 504 };

            self.clock.monotonic_ns += 750 * std.time.ns_per_ms;
            switch (self.mode) {
                .transport => return error.ConnectionRefused,
                .cancel => self.signal.cancel(),
                .expire => self.clock.monotonic_ns += std.time.ns_per_s,
                .not_leader => {
                    const headers = try a.alloc(http_common.Header, 1);
                    errdefer a.free(headers);
                    const key = try a.dupe(u8, http_common.metadata_not_leader_header);
                    errdefer a.free(key);
                    headers[0] = .{ .name = key, .value = try a.dupe(u8, http_common.metadata_not_leader_value) };
                    return .{ .status = 503, .headers = headers };
                },
            }
            return error.ConnectionRefused;
        }
    };
    for ([_]Mode{ .transport, .not_leader, .cancel, .expire }) |mode| {
        var clock = try Clock.init(.{ .monotonic_ns = 17 * std.time.ns_per_s });
        defer clock.deinit();
        var executor = Executor{ .clock = &clock, .mode = mode };
        var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
        const budget = RequestBudget{ .io = clock.io(), .deadline_ns = 18 * std.time.ns_per_s + 501 * std.time.ns_per_ms, .cancellation = &executor.signal };
        const result = client.fetchPrivacyPolicyBinding("http://metadata.test", "docs", budget);
        try std.testing.expectError(if (mode == .cancel) error.Cancelled else error.CatalogRoutingSnapshotTimeout, result);
        try std.testing.expectEqual(@as(usize, if (mode == .cancel or mode == .expire) 1 else 2), executor.calls);
    }
}

test "system catalog direct read carries identity and deadline without a discovery RPC" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        calls: usize = 0,
        valid_identity: bool = true,
        unavailable_body: ?[]const u8 = null,
        observed: bool = false,
        timing_reply: ?[]const u8 = null,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            try std.testing.expectEqual(@as(?u32, 25), request.timeout_ms);
            try std.testing.expectEqualStrings("0", request.header(routes.Routes.raft_mutation_forwards_remaining_header).?);
            try std.testing.expectEqualStrings("false", request.header(routes.Routes.raft_mutation_campaign_allowed_header).?);
            const field = MetadataHttpClient.CatalogTiming.header;
            try std.testing.expectEqual(self.observed, request.header(field) != null);
            const headers = try a.alloc(http_common.Header, if (self.timing_reply != null) 3 else 2);
            if (self.timing_reply) |reply| headers[2] = .{ .name = try a.dupe(u8, field), .value = try a.dupe(u8, reply) };
            headers[0] = .{ .name = try a.dupe(u8, "x-antfly-catalog-metadata-group"), .value = try a.dupe(u8, "9") };
            headers[1] = .{ .name = try a.dupe(u8, "x-antfly-catalog-metadata-incarnation"), .value = try a.dupe(u8, if (self.valid_identity) "11111111111111111111111111111111" else "invalid") };
            return .{ .status = if (self.unavailable_body == null) 200 else 503, .headers = headers, .body = try a.dupe(u8, self.unavailable_body orelse "null") };
        }
    };
    var executor = Executor{};
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const read = try client.readSystemCatalog("http://metadata.invalid", .{ .resolve = .{ .table = "a.b" } }, 25, null);
    defer read.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    try std.testing.expectEqual(@as(u64, 9), read.metadata_group_id);
    try std.testing.expectEqualStrings("null", read.body);
    executor.valid_identity = false;
    try std.testing.expectError(error.InvalidMetadataIncarnation, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    try std.testing.expectError(error.Timeout, client.readSystemCatalog("http://metadata.invalid", .snapshot, 0, null));
    try std.testing.expectError(error.InvalidCatalogMutation, client.readSystemCatalog("http://metadata.invalid", .{ .mutate = .{ .mutation = .{ .action = .create, .kind = .database, .name = "denied" } } }, 25, null));
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor.unavailable_body = "CatalogPublicationProofPending";
    try std.testing.expectError(error.CatalogPublicationProofPending, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.unavailable_body = "NotLeader";
    try std.testing.expectError(error.NotLeader, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    try std.testing.expectEqual(@as(usize, 4), executor.calls);

    // Require a valid catalog identity, even on a fully timed response.
    // Missing or unrecognized timing fields never cause another request.
    executor = .{ .observed = true };
    var profile: MetadataHttpClient.CatalogTiming = .{};
    const lookup = @import("../system_catalog/server_call.zig").Call{ .resolve_many = .{ .targets = &.{.{ .table = "docs" }} } };
    for ([_]?[]const u8{ null, "bad", "10,1,2,4,3,1,1" }) |reply| {
        executor.timing_reply = reply;
        const observed = try client.readSystemCatalogObserved("http://metadata.invalid", lookup, 25, null, &profile);
        defer observed.deinit(alloc);
        try std.testing.expectEqualStrings("null", observed.body);
    }
    executor.valid_identity = false;
    try std.testing.expectError(error.InvalidMetadataIncarnation, client.readSystemCatalogObserved("http://metadata.invalid", lookup, 25, null, &profile));
    try std.testing.expectEqual(4, executor.calls);
    try std.testing.expectEqual(4, profile.attempts);
    try std.testing.expectEqual(1, profile.observed);
    try std.testing.expectEqual(3, profile.apply_wait_ns);
    try std.testing.expectEqual(1, profile.wait_samples);
}

test "store-root enrollment status is a body-bound admin read and preserves pending and conflicting identities" {
    const alloc = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        pending: bool = false,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            try authority.verify("enrollment-admin-secret", "enrollment-admin-issuer", .admin, request.body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.pending) return .{ .status = 503, .body = try a.dupe(u8, "MetadataMutationOutcomeUnknown") };
            return .{ .status = 409, .body = try a.dupe(u8, "StoreRootEnrollmentChanged") };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("enrollment-admin-secret", "enrollment-admin-issuer");
    const identity: @import("store_root_enrollment.zig").Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 3,
        .store_id = 5,
        .root_incarnation = 7,
        .public_key = @splat(1),
    };
    executor.pending = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.readSystemCatalog("http://metadata.invalid", .{ .store_root_enrollment_status = identity }, 25, null));
    executor.pending = false;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, client.readSystemCatalog("http://metadata.invalid", .{ .store_root_enrollment_status = identity }, 25, null));
    // A missing issuer is an enrollment failure. Retrying the same DDL
    // against a newer catalog revision cannot repair a missing verifier.
    inline for (.{ "signing", "schema_signing" }) |field| {
        var work: @import("../system_catalog/replication/installation.zig").WorkRequest = .{};
        @field(work, field) = identity;
        try std.testing.expectError(error.StoreRootEnrollmentChanged, client.readSystemCatalog("http://metadata.invalid", .{ .sql_publication_capture_work = work }, 25, null));
    }
}

test "metadata http client bounds graph publication readiness and requires a versioned identity" {
    const a = std.testing.allocator;
    const Executor = struct {
        status: u16 = 426,
        body: []const u8 = "",

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(.POST, request.method);
            try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.internal_graph_publication_journal_readiness));
            try std.testing.expectEqual(@as(?usize, 1024), request.max_response_bytes);
            if (self.body.len > request.max_response_bytes.?) return error.ResponseTooLarge;
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const endpoint = "http://metadata.invalid";
    try std.testing.expect((try client.graphPublicationJournalReadiness(endpoint, null)) == null);

    executor.status = 200;
    const incarnation = "0123456789abcdef0123456789abcdef";
    const floor = topology_protocol.graph_publication_journal_version;
    const ready_version = std.fmt.comptimePrint("{d}", .{floor});
    executor.body = "{\"activated_version\":" ++ std.fmt.comptimePrint("{d}", .{floor - 1}) ++ ",\"metadata_group_id\":7,\"metadata_incarnation\":\"" ++ incarnation ++ "\"}";
    try std.testing.expectError(error.InvalidStoreRootReadinessResponse, client.graphPublicationJournalReadiness(endpoint, null));
    executor.body = "{\"activated_version\":" ++ ready_version ++ ",\"metadata_group_id\":7}";
    try std.testing.expectError(error.InvalidStoreRootReadinessResponse, client.graphPublicationJournalReadiness(endpoint, null));
    executor.body = "{\"activated_version\":" ++ ready_version ++ ",\"metadata_group_id\":7,\"metadata_incarnation\":\"" ++ incarnation ++ "\"}";
    const result = (try client.graphPublicationJournalReadiness(endpoint, null)).?;
    try std.testing.expectEqual(floor, result.activated_version);
    try std.testing.expectEqual(@as(u64, 7), result.metadata_group_id);
    try std.testing.expectEqualStrings(incarnation, &result.metadata_incarnation);

    const oversized: [1025]u8 = @splat(' ');
    executor.body = &oversized;
    try std.testing.expectError(error.InvalidStoreRootReadinessResponse, client.graphPublicationJournalReadiness(endpoint, null));
}

test "system catalog index prepare unsupported owner returns after one request" {
    const a = std.testing.allocator;
    const Executor = struct {
        calls: usize = 0,
        status: u16 = 501,
        body: []const u8 = "UnsupportedNativeIndexOwner",
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("index-authority-test-secret", "index-authority-test");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .relational_index_prepare = .{
        .guard = .{ .target = .{ .name = "usage_records" }, .logical_table = "usage_records", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(1) },
        .index_name = "expression_unique",
    } };
    try std.testing.expectError(error.UnsupportedNativeIndexOwner, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    executor.body = "UnsupportedNativeIndexOwner suffix";
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    executor.body = "UnsupportedNativeIndexOwner";
    executor.status = 503;
    try std.testing.expectError(error.NotLeader, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    executor.status = 501;
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    try std.testing.expectEqual(@as(usize, 4), executor.calls);
}

test "system catalog schema validation binary submissions bind raw grants exact receipts and single attempt delivery" {
    try std.testing.expectEqual(1, lifecycleOwnerBudget(1));
    try std.testing.expectEqual(23, lifecycleOwnerBudget(25));
    try std.testing.expectEqual(4750, lifecycleOwnerBudget(5000));
    const a = std.testing.allocator;
    const ledger = @import("schema_validation/ledger.zig");
    const barriers = @import("schema_validation/publication.zig");
    const receipts = @import("schema_validation/receipt.zig");
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        command: []const u8,
        body: []const u8,
        status: u16 = 200,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_committed,
        media: []const u8 = "application/json",
        failure: ?anyerror = null,
        not_sent: bool = false,
        expected_grant: ?[]const u8 = null,
        duplicate_outcome: bool = false,
        calls: usize = 0,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, req.uri, routes.Routes.internal_schema_validation));
            const owner_ms = try std.fmt.parseInt(u32, req.header(routes.Routes.raft_mutation_remaining_ms_header).?, 10);
            try std.testing.expectEqual(lifecycleOwnerBudget(req.timeout_ms.?), owner_ms);
            try std.testing.expect(owner_ms < req.timeout_ms.?);
            try std.testing.expectEqualStrings("application/octet-stream", req.content_type.?);
            try std.testing.expectEqualSlices(u8, self.command, req.body);
            try std.testing.expect(req.header(internal_service_auth.header_name) != null);
            try std.testing.expectEqualStrings("0", req.header(routes.Routes.raft_mutation_forwards_remaining_header).?);
            try std.testing.expectEqualStrings("false", req.header(routes.Routes.raft_mutation_campaign_allowed_header).?);
            try std.testing.expectEqual(@as(?usize, 16 * 1024), req.max_response_bytes);
            if (self.expected_grant) |grant| try std.testing.expectEqualStrings(grant, req.header(authority.header_name).?);
            try authority.verify("schema-grant-secret", "schema-test", if (ledger.requiresAdmissionAuthority(self.command)) .admin else .read, req.body, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), req.header(authority.header_name).?);
            if (self.failure) |err| {
                if (self.not_sent) req.delivery_tracker.?.markNotSent();
                return err;
            }
            const body = try alloc.dupe(u8, self.body);
            errdefer alloc.free(body);
            const headers = try alloc.alloc(std.meta.Elem(@TypeOf(@as(http_common.HttpResponse, undefined).headers)), 2);
            var initialized: usize = 0;
            errdefer {
                for (headers[0..initialized]) |header| {
                    alloc.free(header.name);
                    alloc.free(header.value);
                }
                alloc.free(headers);
            }
            const second_header = if (self.duplicate_outcome) routes.Routes.raft_mutation_outcome_header else "content-type";
            for (headers, [_][]const u8{ routes.Routes.raft_mutation_outcome_header, second_header }, [_][]const u8{ self.outcome, self.media }) |*header, name, header_value| {
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                header.* = .{ .name = owned_name, .value = try alloc.dupe(u8, header_value) };
                initialized += 1;
            }
            return .{ .status = self.status, .body = body, .headers = headers };
        }
    };
    const head: barriers.Head = .{ .metadata_group_id = 21, .metadata_incarnation = @splat('1'), .table_id = 7, .id = @splat(1), .plan_digest = @splat(2), .owner_count = 2 };
    const terminal = try head.cancel(1, .requested);
    const lookup = ledger.Lookup.fromHead(head);
    const value: ledger.Command = .{ .cancel = .{ .decision = .{ .lookup = lookup, .revision = 1 }, .failure = .requested } };
    const command = try std.json.Stringify.valueAlloc(a, value, .{});
    defer a.free(command);
    const expected = try ledger.commandReceipt(value, terminal);
    const accepted = try std.json.Stringify.valueAlloc(a, receipts.Observation{ .lookup = lookup, .head = terminal, .observed = expected.expected }, .{});
    defer a.free(accepted);
    var executor: Executor = .{ .command = command, .body = accepted };
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "schema-test");
    _ = client.withSettingAuthority("schema-grant-secret", "schema-test");
    const good = try client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .schema_validation_submit = command }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null);
    defer a.free(good);
    try std.testing.expectEqualStrings(accepted, good);
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    try std.testing.expectError(error.Forbidden, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, true, null));
    try std.testing.expectError(error.Timeout, client.submitSchemaValidationControlled("http://metadata.invalid", command, 0, false, null));
    try std.testing.expectError(error.InvalidGenerationPublication, client.submitSchemaValidationControlled("http://metadata.invalid", "{}", 25, false, null));
    var canceled: http_common.RequestCancellation = .{};
    canceled.cancel();
    try std.testing.expectError(error.Cancelled, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, &canceled));
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    {
        const persisted_grant = try client.prepareSchemaValidationGrant(command, false);
        defer a.free(persisted_grant);
        executor.expected_grant = persisted_grant;
        defer executor.expected_grant = null;
        try std.testing.expectEqual(@as(usize, 1), executor.calls);
        var delivery: http_common.RequestDeliveryTracker = .{};
        const exact = try client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", command, persisted_grant, 25, false, null, &delivery);
        defer a.free(exact);
        try std.testing.expectEqualStrings(accepted, exact);
        const sent = executor.calls;
        const expired_grant = try authority.sign(a, "schema-grant-secret", "schema-test", .read, command, 0);
        defer a.free(expired_grant);
        try std.testing.expectError(error.Forbidden, client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", command, expired_grant, 25, false, null, &delivery));
        try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, delivery.load());
        var different = value;
        different.cancel.decision.revision += 1;
        const changed_command = try std.json.Stringify.valueAlloc(a, different, .{});
        defer a.free(changed_command);
        try std.testing.expectError(error.Forbidden, client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", changed_command, persisted_grant, 25, false, null, &delivery));
        try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, delivery.load());
        try std.testing.expectError(error.Forbidden, client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", "{}", persisted_grant, 25, false, null, &delivery));
        try std.testing.expectEqual(sent, executor.calls); // No renewal/rebind sends.
        executor.failure = error.ConnectionResetByPeer;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", command, persisted_grant, 25, false, null, &delivery));
        try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.unknown, delivery.load());
        try std.testing.expectEqual(sent + 1, executor.calls); // No hidden replay.
        executor.not_sent = true;
        try std.testing.expectError(error.RaftMutationRequestNotSent, client.submitSchemaValidationWithGrantControlled("http://metadata.invalid", command, persisted_grant, 25, false, null, &delivery));
        try std.testing.expectEqual(http_common.RequestDeliveryTracker.State.not_sent, delivery.load());
        executor.not_sent = false;
        executor.failure = null;
    }
    for (0..5) |mode| {
        executor.body = if (mode == 0) "{}" else if (mode == 1) "InvalidGenerationPublication" else accepted;
        executor.status = if (mode == 1) 400 else 200;
        executor.outcome = if (mode == 2) routes.Routes.raft_mutation_outcome_unknown else if (mode == 3) routes.Routes.raft_mutation_outcome_not_proposed else routes.Routes.raft_mutation_outcome_committed;
        executor.media = if (mode == 4) "application/octet-stream" else "application/json";
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    }
    executor.status = 400;
    executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    executor.body = "InvalidGenerationPublication";
    try std.testing.expectError(error.InvalidGenerationPublication, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    executor.body = "InvalidGenerationPublication suffix";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    executor.status = 503;
    for ([_][]const u8{ "metadata authority unavailable", "MetadataSnapshotUnavailable", "MetadataLinearizableReadTimeout" }) |rejection| {
        executor.body = rejection;
        executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
        try std.testing.expectError(error.NotLeader, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
        executor.duplicate_outcome = true;
        executor.media = routes.Routes.raft_mutation_outcome_unknown;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
        executor.duplicate_outcome = false;
        executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    }
    executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    executor.body = "MetadataSnapshotUnavailable suffix";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    executor.failure = error.ConnectionResetByPeer;
    const before = executor.calls;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    try std.testing.expectEqual(before + 1, executor.calls);
    executor.not_sent = true;
    try std.testing.expectError(error.RaftMutationRequestNotSent, client.submitSchemaValidationControlled("http://metadata.invalid", command, 25, false, null));
    executor.failure = null;
    executor.not_sent = false;
    // Framing contract only: deliberately unsigned preparation fixtures are
    // not physical admission evidence. ASVI includes non-UTF-8 catalog bytes.
    var fixture = try @import("schema_validation/plan.zig").test_support.PlanFixture.init(a);
    defer fixture.deinit();
    const native = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    const input = try native.encodeInputs(a, .{ fixture.plan().before.schema_json, fixture.plan().after.schema_json, "\x00\xffcatalog", "[\"id\"]" });
    defer a.free(input);
    for (&fixture.intents) |*intent| {
        intent.binding.inputs = native.hash(input);
        intent.binding.fence.catalog_digest = native.hash("\x00\xffcatalog");
    }
    var prepared = try @import("schema_validation/plan.zig").Prepared.init(a, fixture.plan());
    defer prepared.deinit();
    const unsigned: @import("schema_validation/attestation.zig").SignedPreparation = .{
        .value = .{ .binding = prepared.owners[0].binding, .physical_root_incarnation = prepared.owners[0].physical_root_incarnation, .position = null },
        .proof = .{
            .identity = .{ .metadata_incarnation = prepared.head.metadata_incarnation, .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = @splat(0) },
            .reporter_incarnation = 1,
            .authority = if (prepared.owners[0].binding.authority == .native) .{ .native = @splat(1) } else .{ .raft = 42 },
            .root_generation = 1,
            .signature = @splat(0),
        },
    };
    const begin = try ledger.encodeBegin(a, .{ .plan = fixture.plan(), .preparations = &.{ unsigned, unsigned }, .inputs = &.{input} });
    defer a.free(begin);
    const admitted = try std.json.Stringify.valueAlloc(a, receipts.Observation{ .lookup = .fromHead(prepared.head), .head = prepared.head, .observed = .admission }, .{});
    defer a.free(admitted);
    executor.command = begin;
    executor.body = admitted;
    executor.status = 200;
    executor.outcome = routes.Routes.raft_mutation_outcome_committed;
    executor.media = "application/json";
    const result = try client.submitSchemaValidationControlled("http://metadata.invalid", begin, 25, true, null);
    defer a.free(result);
    try std.testing.expectEqualStrings(admitted, result);
}

test "system catalog schema validation client binds exact identity projection frames and negative replies" {
    const a = std.testing.allocator;
    const read_contract = @import("schema_validation/read.zig");
    const plan = @import("schema_validation/plan.zig");
    const native = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
    var fixture = try plan.test_support.PlanFixture.init(a);
    defer fixture.deinit();
    const frame = try native.encodeInputs(a, .{ fixture.plan().before.schema_json, fixture.plan().after.schema_json, "fixture-catalog", "[\"id\"]" });
    defer a.free(frame);
    for (&fixture.intents) |*intent| {
        intent.binding.inputs = native.hash(frame);
        intent.binding.fence.catalog_digest = native.hash("fixture-catalog");
    }
    var prepared = try plan.Prepared.init(a, fixture.plan());
    defer prepared.deinit();
    const control: read_contract.OwnerControlRead = .{ .head = prepared.head, .owner = prepared.owners[0], .action = .begin, .disposition = .execute };
    const control_bytes = try std.json.Stringify.valueAlloc(a, control, .{});
    defer a.free(control_bytes);
    var request: read_contract.OwnerReadRequest = .{ .lookup = .fromHead(prepared.head), .ordinal = 0 };
    const Executor = struct {
        expected: read_contract.OwnerReadRequest,
        receipt_expected: ?@import("schema_validation/receipt.zig").Request = null,
        work_expected: ?@import("schema_validation/work.zig").Query = null,
        body: []const u8,
        media: ?[]const u8 = null,
        media_field: bool = false,
        group: []const u8 = "21",
        incarnation: []const u8 = "0123456789abcdef0123456789abcdef",
        status: u16 = 200,
        calls: usize = 0,
        lose_reply: bool = false,
        fn realtimeNs(_: *anyopaque) i128 {
            return 100 * std.time.ns_per_s;
        }
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(req.header(internal_service_auth.header_name) != null);
            try std.testing.expectEqual(@as(?usize, if (self.work_expected != null) @import("schema_validation/work.zig").max_wire_bytes else if (self.receipt_expected != null) 16 * 1024 else self.expected.responseLimit()), req.max_response_bytes);
            try std.testing.expectEqualStrings("0", req.header(routes.Routes.raft_mutation_forwards_remaining_header).?);
            try std.testing.expectEqualStrings("false", req.header(routes.Routes.raft_mutation_campaign_allowed_header).?);
            const authority = @import("../system_catalog/setting_authority.zig");
            const grant = req.header(authority.header_name) orelse return error.TestUnexpectedResult;
            try authority.verify("schema-grant-secret", "schema-test", .read, req.body, 100, grant);
            try std.testing.expectError(error.Forbidden, authority.verify("schema-grant-secret", "schema-test", .read, req.body, 161, grant));
            var parsed = try std.json.parseFromSlice(@import("../system_catalog/server_call.zig").Call, alloc, req.body, .{});
            defer parsed.deinit();
            if (self.work_expected) |expected| {
                try std.testing.expect(parsed.value == .schema_validation_work);
                try std.testing.expectEqualDeep(expected, parsed.value.schema_validation_work);
            } else if (self.receipt_expected) |expected| {
                try std.testing.expect(parsed.value == .schema_validation_receipt_read);
                try std.testing.expectEqualDeep(expected, parsed.value.schema_validation_receipt_read);
            } else {
                try std.testing.expect(parsed.value == .schema_validation_owner_read);
                try std.testing.expectEqualDeep(self.expected, parsed.value.schema_validation_owner_read);
            }
            if (self.lose_reply) return error.ConnectionResetByPeer;
            const body = try alloc.dupe(u8, self.body);
            errdefer alloc.free(body);
            const headers = try alloc.alloc(http_common.Header, if (self.media_field) 2 else 3);
            var initialized: usize = 0;
            errdefer {
                for (headers[0..initialized]) |header| {
                    alloc.free(header.name);
                    alloc.free(header.value);
                }
                alloc.free(headers);
            }
            const names = [_][]const u8{ "x-antfly-catalog-metadata-group", "x-antfly-catalog-metadata-incarnation", "content-type" };
            const values = [_][]const u8{ self.group, self.incarnation, self.media orelse if (self.receipt_expected != null or self.work_expected != null) "application/json" else self.expected.contentType() };
            for (headers, names[0..headers.len], values[0..headers.len]) |*header, name, value| {
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                header.* = .{ .name = owned_name, .value = try alloc.dupe(u8, value) };
                initialized += 1;
            }
            const content_type = if (self.media_field) try alloc.dupe(u8, values[2]) else null;
            return .{ .status = self.status, .body = body, .headers = headers, .content_type = content_type };
        }
    };
    var executor: Executor = .{ .expected = request, .body = control_bytes };
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute }, .realtime_ns_fn = Executor.realtimeNs });
    _ = client.withInternalServiceAuth("0123456789abcdef0123456789abcdef", "schema-test");
    _ = client.withSettingAuthority("schema-grant-secret", "schema-test");
    var result = try client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null);
    defer result.deinit();
    try std.testing.expectEqualDeep(control, result.value);
    executor.media_field = true;
    var field_result = try client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null);
    defer field_result.deinit();
    try std.testing.expectEqualDeep(control, field_result.value);
    executor.group = "22";
    try std.testing.expectError(error.MetadataGroupMismatch, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.group = "21";
    executor.incarnation = "11111111111111111111111111111111";
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.incarnation = "0123456789abcdef0123456789abcdef";
    executor.media = "application/octet-stream";
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.media = null;
    var foreign = control;
    foreign.head.id[0] ^= 1;
    const foreign_bytes = try std.json.Stringify.valueAlloc(a, foreign, .{});
    defer a.free(foreign_bytes);
    executor.body = foreign_bytes;
    try std.testing.expectError(error.GenerationPublicationChanged, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.body = control_bytes;
    foreign = control;
    foreign.owner.ordinal = 1;
    const foreign_owner_bytes = try std.json.Stringify.valueAlloc(a, foreign, .{});
    defer a.free(foreign_owner_bytes);
    executor.body = foreign_owner_bytes;
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.body = "{}";
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    executor.body = control_bytes;
    request.action = .freeze;
    executor.expected = request;
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationOwnerControl("http://metadata.invalid", request, 25, null));
    request.action = .begin;
    request.projection = .inputs;
    executor.expected = request;
    executor.body = frame;
    const raw = try client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 25, null);
    defer a.free(raw);
    try std.testing.expectEqualSlices(u8, frame, raw);
    try std.testing.expectError(error.SchemaValidationJobChanged, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, @splat(1), 25, null));
    const corrupt = try a.dupe(u8, frame);
    defer a.free(corrupt);
    corrupt[corrupt.len - 1] ^= 1;
    executor.body = corrupt;
    try std.testing.expectError(error.InvalidSchemaValidationJob, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 25, null));
    executor.body = frame;
    const forwarded = try client.forwardSystemCatalog("http://metadata.invalid", .{ .schema_validation_owner_read = request }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, true);
    defer a.free(forwarded);
    try std.testing.expectEqualSlices(u8, frame, forwarded);
    const before_invalid = executor.calls;
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, @splat(0), 25, null));
    try std.testing.expectError(error.Timeout, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 0, null));
    try std.testing.expectEqual(before_invalid, executor.calls);
    inline for (.{ error.SchemaValidationJobChanged, error.SchemaValidationPublicationRequired, error.InvalidSchemaValidationJob, error.MetadataReplicationPending, error.MetadataIncarnationMismatch, error.TableTopologyProtocolUpgradeRequired, error.UnsupportedOperation }) |err| {
        executor.body = @errorName(err);
        executor.status = system_catalog.httpStatus(err);
        const calls = executor.calls;
        try std.testing.expectError(err, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 25, null));
        try std.testing.expectEqual(calls + 1, executor.calls);
        executor.status = 418;
        try std.testing.expectError(error.RemoteUnavailable, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 25, null));
    }
    executor.status = 200;
    executor.body = frame;
    executor.lose_reply = true;
    const before_loss = executor.calls;
    try std.testing.expectError(error.ConnectionResetByPeer, client.readSchemaValidationOwnerInputs("http://metadata.invalid", request, native.hash(frame), 25, null));
    try std.testing.expectEqual(before_loss + 1, executor.calls);
    const receipts = @import("schema_validation/receipt.zig");
    const receipt_request: receipts.Request = .{ .lookup = request.lookup, .expected = .admission };
    executor.lose_reply = false;
    executor.receipt_expected = receipt_request;
    const accepted = try std.json.Stringify.valueAlloc(a, receipts.Observation{ .lookup = request.lookup, .head = prepared.head, .observed = .admission }, .{});
    defer a.free(accepted);
    executor.body = accepted;
    var receipt = try client.readSchemaValidationReceipt("http://metadata.invalid", receipt_request, 25, null);
    defer receipt.deinit();
    try std.testing.expect(try receipt.value.isAcknowledged(receipt_request));
    const absent = try std.json.Stringify.valueAlloc(a, receipts.Observation{ .lookup = request.lookup }, .{});
    defer a.free(absent);
    executor.body = absent;
    var unknown = try client.readSchemaValidationReceipt("http://metadata.invalid", receipt_request, 25, null);
    defer unknown.deinit();
    try std.testing.expect(!try unknown.value.isAcknowledged(receipt_request));
    executor.group = "22";
    try std.testing.expectError(error.MetadataGroupMismatch, client.readSchemaValidationReceipt("http://metadata.invalid", receipt_request, 25, null));
    executor.group = "21";
    executor.body = "{}";
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSchemaValidationReceipt("http://metadata.invalid", receipt_request, 25, null));
    executor.body = accepted;
    executor.lose_reply = true;
    const before_receipt_loss = executor.calls;
    try std.testing.expectError(error.ConnectionResetByPeer, client.readSchemaValidationReceipt("http://metadata.invalid", receipt_request, 25, null));
    try std.testing.expectEqual(before_receipt_loss + 1, executor.calls);

    // Restoration must not first ask the departed source for ordinary owner
    // permission. The historical image lookup returns one coherent current
    // predecessor, while its raw immutable input stays on the binary path.
    const attestation = @import("schema_validation/attestation.zig");
    const root_seed: [32]u8 = @splat(9);
    const root: @import("antfly_local_sources").storage_db_root_signing_identity.State = .{ .seed = root_seed, .root_incarnation = 7, .public_key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(root_seed)).public_key.toBytes() };
    const owner = prepared.owners[1];
    const parent: @import("schema_validation/parent.zig").Request = .{
        .lookup = request.lookup,
        .ordinal = owner.ordinal,
        .revision = prepared.head.revision,
        .owner_digest = try @import("schema_validation/parent.zig").ownerDigest(owner, prepared.head),
        .signed = try attestation.SignedSnapshotParent.sign(.{
            .binding = owner.binding,
            .origin = .{ .physical_root_incarnation = owner.physical_root_incarnation, .namespace = owner.binding.fence.namespace, .authority = null, .applied = .{ .term = 2, .index = 1 }, .schema_header = null, .transaction_directory = null, .schema_outcomes = null },
            .stream_digest = @splat(23),
            .through_index = 3,
            .completed = .{ .incarnation = 77, .term = 2, .applied_index = 3 },
        }, .{ .metadata_incarnation = prepared.head.metadata_incarnation, .node_id = 2, .store_id = 3, .root_incarnation = root.root_incarnation, .public_key = root.public_key }, 4, 42, 6, root),
    };
    const image = try parent.image();
    var restoration: read_contract.RestorationControl = .{ .head = prepared.head, .owner = owner, .parent = parent };
    const restoration_bytes = try std.json.Stringify.valueAlloc(a, restoration, .{});
    defer a.free(restoration_bytes);
    executor.lose_reply = false;
    executor.receipt_expected = null;
    executor.expected = .{ .lookup = request.lookup, .ordinal = 0, .projection = .parent, .source_image = image };
    executor.body = restoration_bytes;
    var restored = try client.readSchemaValidationRestoration("http://metadata.invalid", request.lookup, image, 25, null);
    defer restored.deinit();
    try std.testing.expectEqualDeep(restoration, restored.value.?);
    restoration.owner = prepared.owners[0];
    const wrong_restoration = try std.json.Stringify.valueAlloc(a, restoration, .{});
    defer a.free(wrong_restoration);
    executor.body = wrong_restoration;
    try std.testing.expectError(error.GenerationPublicationChanged, client.readSchemaValidationRestoration("http://metadata.invalid", request.lookup, image, 25, null));
    executor.body = "null";
    var missing_image = try client.readSchemaValidationRestoration("http://metadata.invalid", request.lookup, image, 25, null);
    defer missing_image.deinit();
    try std.testing.expect(missing_image.value == null);
    executor.expected = .{ .lookup = request.lookup, .ordinal = parent.ordinal, .projection = .recovery_inputs, .source_image = image };
    executor.body = frame;
    const recovery_input = try client.readSchemaValidationRecoveryInputs("http://metadata.invalid", parent, 25, null);
    defer a.free(recovery_input);
    try std.testing.expectEqualSlices(u8, frame, recovery_input);
    executor.body = corrupt;
    try std.testing.expectError(error.InvalidSchemaValidationJob, client.readSchemaValidationRecoveryInputs("http://metadata.invalid", parent, 25, null));
    const fresh = try attestation.SignedPreparation.sign(.{ .binding = owner.binding, .physical_root_incarnation = owner.physical_root_incarnation, .position = .{ .raft = .{ .term = 2, .index = 1 } } }, parent.signed.proof.identity, 5, .{ .raft = 42 }, 6, null, root);
    executor.expected = .{ .lookup = request.lookup, .ordinal = owner.ordinal, .projection = .inputs, .witness = .{ .preparation = fresh } };
    executor.body = frame;
    const resumed_input = try client.readSchemaValidationOwnerInputs("http://metadata.invalid", executor.expected, native.hash(frame), 25, null);
    defer a.free(resumed_input);
    try std.testing.expectEqualSlices(u8, frame, resumed_input);
    var invalid_projection = executor.expected;
    invalid_projection.projection = .recovery_inputs;
    invalid_projection.source_image = image;
    try std.testing.expectError(error.InvalidGenerationPublication, invalid_projection.validate());
    const address = read_contract.OwnerAddress.fromBinding(owner.binding);
    const replay_control: read_contract.ReplayControl = .{ .head = prepared.head, .owner = owner };
    const replay_bytes = try std.json.Stringify.valueAlloc(a, replay_control, .{});
    defer a.free(replay_bytes);
    executor.expected = .{ .lookup = request.lookup, .ordinal = 0, .projection = .replay, .source_owner = address };
    executor.body = replay_bytes;
    var replay = try client.readSchemaValidationReplay("http://metadata.invalid", request.lookup, address, 25, null);
    defer replay.deinit();
    try std.testing.expectEqualDeep(replay_control, replay.value.?);
    executor.expected = .{ .lookup = request.lookup, .ordinal = owner.ordinal, .projection = .replay_inputs, .source_owner = address };
    executor.body = frame;
    const replay_input = try client.readSchemaValidationReplayInputs("http://metadata.invalid", replay_control, 25, null);
    defer a.free(replay_input);
    try std.testing.expectEqualSlices(u8, frame, replay_input);
    executor.body = corrupt;
    try std.testing.expectError(error.InvalidSchemaValidationJob, client.readSchemaValidationReplayInputs("http://metadata.invalid", replay_control, 25, null));
    const work = @import("schema_validation/work.zig");
    const work_query: work.Query = .{ .group = request.lookup.group, .metadata_incarnation = request.lookup.metadata_incarnation };
    const work_bytes = try std.json.Stringify.valueAlloc(a, work.Page{}, .{});
    defer a.free(work_bytes);
    executor.work_expected = work_query;
    executor.body = work_bytes;
    var discovered = try client.readSystemCatalog("http://metadata.invalid", .{ .schema_validation_work = work_query }, 25, null);
    defer discovered.deinit(a);
    try std.testing.expectEqualSlices(u8, work_bytes, discovered.body);
    executor.group = "22";
    try std.testing.expectError(error.MetadataGroupMismatch, client.readSystemCatalog("http://metadata.invalid", .{ .schema_validation_work = work_query }, 25, null));
    executor.group = "21";
    executor.incarnation = "11111111111111111111111111111111";
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.readSystemCatalog("http://metadata.invalid", .{ .schema_validation_work = work_query }, 25, null));
    executor.incarnation = "0123456789abcdef0123456789abcdef";
    executor.media = "application/octet-stream";
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSystemCatalog("http://metadata.invalid", .{ .schema_validation_work = work_query }, 25, null));
    executor.media = null;
    executor.lose_reply = true;
    const before_work_loss = executor.calls;
    try std.testing.expectError(error.ConnectionResetByPeer, client.readSystemCatalog("http://metadata.invalid", .{ .schema_validation_work = work_query }, 25, null));
    try std.testing.expectEqual(before_work_loss + 1, executor.calls);
}

fn catalogResponseLimit(input: @import("../system_catalog/server_call.zig").Call) ?usize {
    const publication = @import("relational_index/publication.zig");
    return switch (input) {
        .transaction_session_read => @import("transaction_session_wire.zig").max_read_response_bytes,
        .transaction_session_compare => 64,
        .restore_coordinator_read, .restore_coordinator_apply => @import("restore_staging.zig").max_encoded_bytes,
        .restore_worker_apply => |write| if (write.progress_only) 4096 else @import("restore_staging.zig").max_encoded_bytes,
        .restore_coordinator_progress, .restore_coordinator_receipt, .restore_coordinator_ack => 4096,
        .backup_cohort_read => @import("antfly_local_sources").metadata_backup_cohort.Job.max_encoded_bytes,
        .backup_cohort_first => 2 * @import("antfly_local_sources").metadata_backup_cohort.Job.max_encoded_bytes + 1024,
        .backup_cohort_write => 16,
        .sql_index_annotations => @import("antfly_local_sources").system_catalog_domain.object_annotations.max_index_description_bytes,
        .relational_index_prepare => publication.PrepareCut.max_wire_bytes,
        .relational_index_status, .relational_index_begin, .relational_index_admission_status => publication.AdmissionStatus.max_wire_bytes,
        .relational_index_publish_decide, .relational_index_publish_status => publication.DecisionStatus.max_wire_bytes,
        .relational_index_cancel, .relational_index_cancel_status => publication.CancellationStatus.max_wire_bytes,
        .relational_index_source_accept, .relational_index_source_accept_status, .relational_index_source_complete => 16 * 1024,
        .schema_validation_owner_read => |request| request.responseLimit(),
        .schema_validation_receipt_read => 16 * 1024,
        .schema_validation_discover => 1024,
        .schema_validation_work => @import("schema_validation/work.zig").max_wire_bytes,
        .schema_validation_prepare => @import("schema_validation/admission.zig").max_wire_bytes,
        .scope_retirement_work => 8192,
        .store_report_basis => 4096,
        .managed_file_work_page => |work| @as(usize, @min(work.limit, @import("managed_table_file.zig").max_work_page_items)) * 512 + 128,
        .managed_file_offer_assignment => @import("managed_table_file.zig").max_offer_bytes,
        .advance_managed_table => @import("managed_table_birth.zig").EnrollmentStatus.max_encoded_bytes + 64,
        .reserve_managed_cohort_files => 256,
        .change_managed_checkpoint => @import("managed_checkpoint_change.zig").Progress.max_wire_bytes,
        .assemble_managed_replica_cohort => @import("managed_replica_cohort.zig").max_bytes,
        .managed_cohort_attestation_scope => @import("managed_replica_cohort.zig").max_attestation_bytes,
        .native_primary_preparation_cut, .native_primary_writer_cut, .native_primary_writer_resume_cut, .native_primary_canceled_restore_mount => @import("native_primary_birth.zig").max_cut_bytes,
        .native_primary_reclaim_cut => @import("native_primary_birth.zig").Retirement.ReclaimCut.max_encoded_bytes,
        .native_primary_canceled_restore_reclaim_cut => @import("native_primary_birth.zig").max_cut_bytes,
        .prepare_native_primary_create, .prepare_native_primary_mounts => 64 * 1024,
        .publish_native_primary_routes, .confirm_native_canceled_restore_drained_voter, .confirm_native_restore_range, .publish_native_restore_table, .observe_native_restore_publication, .begin_native_primary_retirement, .fence_native_primary_range, .release_native_primary_name, .native_primary_drop_target, .drop_native_primary_table, .verify_native_primary_retirement_support => 1024,
        .advance_native_primary_retirement => @import("native_primary_birth.zig").Retirement.Progress.max_encoded_bytes,
        .drain_native_primary_table => @import("native_primary_birth.zig").Retirement.DrainProgress.max_encoded_bytes,
        .native_primary_retirement_route => @import("native_primary_birth.zig").Retirement.Route.max_encoded_bytes,
        .native_primary_canceled_restore_range, .advance_native_canceled_restore_range => @import("native_primary_birth.zig").CanceledRestoreRange.max_encoded_bytes,
        .native_primary_drain_scope => @import("native_primary_birth.zig").Retirement.DrainScope.max_encoded_bytes,
        .native_primary_backup_plan => @import("native_primary_birth.zig").BackupPlan.max_encoded_bytes,
        .native_primary_restore_route => @import("native_primary_birth.zig").RestoreRoute.max_encoded_bytes,
        .native_primary_point_route, .native_primary_backup_route => @import("native_primary_birth.zig").PointRoute.max_encoded_bytes,
        .managed_file_provision_ticket => @import("managed_table_file.zig").max_ticket_bytes,
        .managed_raft_bootstrap_ticket => @import("managed_table_file.zig").max_bootstrap_ticket_bytes,
        .start_managed_checkpoint_policy => @import("managed_checkpoint_rollout.zig").StartResult.max_wire_bytes,
        .managed_checkpoint_authority => |query| if (query.handoff != null)
            @import("managed_checkpoint_handoff.zig").max_wire_bytes
        else if (query.assignment != null)
            @import("managed_checkpoint_assignment.zig").max_wire_bytes
        else if (query.preview != null)
            @import("managed_checkpoint_preview.zig").max_wire_bytes
        else if (query.include_transfer_binding == true)
            @import("managed_checkpoint_policy.zig").TransferAuthority.max_wire_bytes
        else
            @import("managed_checkpoint_policy.zig").Authority.max_wire_bytes,
        .managed_table_file, .managed_table_readiness, .seal_managed_table, .advance_managed_table_grants, .publish_managed_table => 768,
        .managed_table_enrollment_status => @import("managed_table_birth.zig").EnrollmentStatus.max_encoded_bytes,
        .managed_table_point_route => @import("managed_table_birth.zig").PointRoute.max_encoded_bytes,
        .managed_table_range_plan => @import("managed_table_birth.zig").RangePlan.max_encoded_bytes,
        .quepaxa_replica_admission => @import("initial_placement.zig").Admission.max_wire_bytes,
        .sql_relation_boot_read => |query| if (query.recovery_capture != null) @import("../system_catalog/trigger_snapshot.zig").max_snapshot_bytes else 64 * 1024,
        .sql_relation_boot_submit => 64 * 1024,
        .sql_publication_capture_work => @import("../system_catalog/replication/installation.zig").max_work_bytes,
        .sql_graph_preparation_read => @import("../system_catalog/trigger_snapshot.zig").max_snapshot_bytes + 512,
        .sql_graph_preparation_admit, .sql_graph_preparation_outcome => @import("../system_catalog/sequence_outcomes.zig").max_record_bytes,
        .sql_relation_lifetime_page => 128 * @import("sql/relation_lifecycle/lifetimes.zig").max_record_bytes,
        .scope_retirement_prepare, .scope_retirement_manifest => @import("antfly_local_sources").system_catalog_domain.scope_retirement.max_manifest_bytes,
        .scope_retirement_observation => 16384,
        .table_retirement_prepare, .table_retirement_effects => @import("retirement/table/manifest.zig").max_bytes,
        .sql_sequence_snapshot => |request| if (request.prepare_retirement) @import("../system_catalog/sequence_catalog.zig").Snapshot.max_retirement_bytes else null,
        .schema_validation_status => @import("schema_validation/admission.zig").Status.max_wire_bytes,
        else => null,
    };
}

test "relational index publication ACK client binds read grants and never retries an ambiguous mutation" {
    const alloc = std.testing.allocator;
    const publication = @import("relational_index/publication.zig");
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        body: []const u8,
        status: u16 = 200,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_committed,
        calls: usize = 0,
        wrong_cluster: bool = false,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            var call = try std.json.parseFromSlice(@import("../system_catalog/server_call.zig").Call, a, request.body, .{});
            defer call.deinit();
            try authority.verify("index-ack-secret", "index-ack", if (call.value.requiresAdministrativeGrant()) .admin else .read, request.body, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const mutation = call.value.isMutation();
            try std.testing.expect(call.value.isRelationalIndexOwnerCall());
            if (call.value == .relational_index_prepare) try std.testing.expectEqual(@as(?usize, publication.PrepareCut.max_wire_bytes), request.max_response_bytes);
            if (call.value == .relational_index_status or call.value == .relational_index_begin or call.value == .relational_index_admission_status) try std.testing.expectEqual(@as(?usize, publication.AdmissionStatus.max_wire_bytes), request.max_response_bytes);
            if (call.value == .relational_index_source_accept_status or call.value == .relational_index_source_accept or call.value == .relational_index_source_complete) try std.testing.expectEqual(@as(?usize, 16 * 1024), request.max_response_bytes);
            if (call.value == .relational_index_publish_status or call.value == .relational_index_publish_decide) try std.testing.expectEqual(@as(?usize, publication.DecisionStatus.max_wire_bytes), request.max_response_bytes);
            if (call.value == .relational_index_cancel_status or call.value == .relational_index_cancel) try std.testing.expectEqual(@as(?usize, publication.CancellationStatus.max_wire_bytes), request.max_response_bytes);
            var response: http_common.HttpResponse = .{ .status = self.status, .body = try a.dupe(u8, self.body) };
            errdefer response.deinit(a);
            const headers = try a.alloc(http_common.Header, if (mutation) 1 else 2);
            var count: usize = 0;
            errdefer {
                for (headers[0..count]) |*header| header.deinit(a);
                a.free(headers);
            }
            const names = [_][]const u8{ if (mutation) routes.Routes.raft_mutation_outcome_header else "x-antfly-catalog-metadata-group", "x-antfly-catalog-metadata-incarnation" };
            const values = [_][]const u8{ if (mutation) self.outcome else "13", if (self.wrong_cluster) "22222222222222222222222222222222" else "11111111111111111111111111111111" };
            for (headers, 0..) |*header, i| {
                const name = try a.dupe(u8, names[i]);
                errdefer a.free(name);
                header.* = .{ .name = name, .value = try a.dupe(u8, values[i]) };
                count += 1;
            }
            response.headers = headers;
            return response;
        }
    };
    const request = try publication.testing.fencedAck();
    const pending = publication.testing.pendingAckStatus(request);
    const complete = try std.json.Stringify.valueAlloc(alloc, try publication.testing.completeAckStatus(request), .{});
    defer alloc.free(complete);
    const absent = try std.json.Stringify.valueAlloc(alloc, pending, .{});
    defer alloc.free(absent);
    var executor: Executor = .{ .body = complete };
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("index-ack-secret", "index-ack");
    _ = client.withInternalServiceAuth("index-ack-service-secret-0123456789", "index-ack");
    try std.testing.expect(try (try client.relationalIndexOwnerAck("http://metadata.invalid", request, 25)).isAcknowledged(request));
    executor.body = absent;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.relationalIndexOwnerAck("http://metadata.invalid", request, 25));
    executor.status = 409;
    executor.body = "IndexOwnerReceiptChanged";
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.relationalIndexOwnerAck("http://metadata.invalid", request, 25));
    executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, client.relationalIndexOwnerAck("http://metadata.invalid", request, 25));
    try std.testing.expectError(error.Timeout, client.relationalIndexOwnerAck("http://metadata.invalid", request, 0));
    try std.testing.expectEqual(@as(usize, 4), executor.calls);
    executor.status = 200;
    executor.body = absent;
    try std.testing.expect(!try (try client.relationalIndexOwnerAckStatus("http://metadata.invalid", request, 25, null)).isAcknowledged(request));
    executor.wrong_cluster = true;
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.relationalIndexOwnerAckStatus("http://metadata.invalid", request, 25, null));
    try std.testing.expectEqual(@as(usize, 6), executor.calls);
    // Synthetic accepted head qualifies transport ownership and cluster binding,
    // not delivery authority or a durable metadata acceptance transaction.
    const journal = @import("relational_index/delivery_journal.zig");
    var accepted_head: journal.Head = .{ .metadata_incarnation = @splat('1'), .binding_digest = @splat(2), .scope_digest = @splat(3), .ordinal = 1, .rows = 0, .batch_rows = 0, .source_sequence = 4, .batch_digest = @splat(5), .logical_digest = @splat(6), .previous_decision = @splat(0), .decision_digest = @splat(0), .accepted_root = @splat(7), .provenance = @splat(0), .previous_rows = 0, .previous_provenance = @splat(0), .state = .ready };
    accepted_head.decision_digest = accepted_head.accepted().computedDigest();
    var provenance = std.crypto.hash.Blake3.init(.{});
    provenance.update("antfly/private-unique-accepted-provenance/v1");
    provenance.update(&accepted_head.previous_provenance);
    provenance.update(&accepted_head.decision_digest);
    provenance.update(&accepted_head.accepted_root);
    provenance.final(&accepted_head.provenance);
    _ = try accepted_head.encode();
    const query: journal.Query = .{ .table_id = request.table_id, .group_id = request.signed.receipt.owner.group_id, .id = request.signed.receipt.owner.plan_id };
    const status_bytes = try std.json.Stringify.valueAlloc(alloc, journal.Status{ .query = query, .head = accepted_head }, .{});
    defer alloc.free(status_bytes);
    executor.body = status_bytes;
    executor.wrong_cluster = false;
    const source_status = try client.relationalIndexSourceAcceptanceStatus("http://metadata.invalid", query, 25, null);
    try std.testing.expectEqual(accepted_head.decision_digest, source_status.head.?.decision_digest);
    executor.wrong_cluster = true;
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.relationalIndexSourceAcceptanceStatus("http://metadata.invalid", query, 25, null));
    var canceled: http_common.RequestCancellation = .{};
    canceled.cancel();
    const before = executor.calls;
    try std.testing.expectError(error.Cancelled, client.acceptRelationalIndexSourceControlled("http://metadata.invalid", undefined, 25, &canceled));
    try std.testing.expectError(error.Cancelled, client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_source_accept = undefined }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, &canceled));
    try std.testing.expectError(error.Cancelled, client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_publish_decide = undefined }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, &canceled));
    try std.testing.expectError(error.Cancelled, client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_publish_status = undefined }, 25, &canceled));
    try std.testing.expectError(error.Cancelled, client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_admission_status = undefined }, 25, &canceled));
    try std.testing.expectError(error.Cancelled, client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_cancel_status = undefined }, 25, &canceled));
    try std.testing.expectError(error.Cancelled, client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_cancel = undefined }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, &canceled));
    try std.testing.expectEqual(before, executor.calls);
    executor.wrong_cluster = false;
    executor.outcome = routes.Routes.raft_mutation_outcome_committed;
    executor.body = "{}";
    const decision: publication.DecidePublish = .{ .table_id = request.table_id, .id = request.signed.receipt.owner.plan_id, .expected_revision = 1 };
    const admission: publication.AdmissionRequest = .{ .table_id = decision.table_id, .id = decision.id, .plan_digest = request.signed.receipt.owner.plan_digest, .metadata_incarnation = @splat('1') };
    const admission_bytes = try std.json.Stringify.valueAlloc(alloc, publication.AdmissionStatus{ .metadata_incarnation = admission.metadata_incarnation }, .{});
    defer alloc.free(admission_bytes);
    executor.body = admission_bytes;
    const admission_status = try client.relationalIndexAdmissionStatus("http://metadata.invalid", admission, 25, null);
    try std.testing.expect(!try admission_status.isAdmitted(admission));
    executor.wrong_cluster = true;
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.relationalIndexAdmissionStatus("http://metadata.invalid", admission, 25, null));
    executor.wrong_cluster = false;
    executor.body = "{}";
    const decision_status = try client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_publish_status = decision }, 25, null);
    defer decision_status.deinit(alloc);
    const decision_reply = try client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_publish_decide = decision }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null);
    defer alloc.free(decision_reply);
    const cancel: publication.CancelDecision = .{ .table_id = decision.table_id, .id = decision.id, .expected_revision = decision.expected_revision, .failure = .requested };
    const cancel_status = try client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_cancel_status = cancel }, 25, null);
    defer cancel_status.deinit(alloc);
    const cancel_reply = try client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_cancel = cancel }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null);
    defer alloc.free(cancel_reply);
    var plan_arena = std.heap.ArenaAllocator.init(alloc);
    defer plan_arena.deinit();
    const beginning: publication.BeginRequest = .{ .metadata_incarnation = @splat('1'), .begin = .{ .plan = try publication.testing.plan(plan_arena.allocator()) } };
    const begin_call: @import("../system_catalog/server_call.zig").Call = .{ .relational_index_begin = beginning };
    const begin_calls_before = executor.calls;
    try std.testing.expectError(error.Forbidden, client.forwardSystemCatalogControlled("http://metadata.invalid", begin_call, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null));
    try std.testing.expectEqual(begin_calls_before, executor.calls);
    const begin_reply = try client.forwardSystemCatalogControlled("http://metadata.invalid", begin_call, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, true, null);
    defer alloc.free(begin_reply);
    const prepare_reply = try client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_prepare = .{ .guard = beginning.begin.plan.table_guard, .index_name = beginning.begin.plan.index_name } }, 25, null);
    defer prepare_reply.deinit(alloc);
    const scoped: publication.StatusRequest = .{ .guard = beginning.begin.plan.table_guard, .index_name = beginning.begin.plan.index_name, .admission = admission };
    executor.body = admission_bytes;
    try std.testing.expect(!try (try client.relationalIndexStatus("http://metadata.invalid", scoped, 25, null)).isAdmitted(admission));
    executor.wrong_cluster = true;
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.relationalIndexStatus("http://metadata.invalid", scoped, 25, null));
    executor.wrong_cluster = false;
    executor.status = 409;
    executor.body = "MetadataReplicationPending";
    executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    try std.testing.expectError(error.MetadataReplicationPending, client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_publish_decide = decision }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null));
    try std.testing.expectError(error.MetadataReplicationPending, client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_publish_status = decision }, 25, null));
    try std.testing.expectError(error.MetadataReplicationPending, client.forwardSystemCatalogControlled("http://metadata.invalid", .{ .relational_index_cancel = cancel }, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, false, null));
    try std.testing.expectError(error.MetadataReplicationPending, client.readSystemCatalog("http://metadata.invalid", .{ .relational_index_cancel_status = cancel }, 25, null));
}

test "system catalog relation replacement preserves private grants and definitive ownership rejection" {
    const alloc = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        response_status: u16 = 405,
        response_body: []const u8 = "ExtensionOwnedObject",
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try authority.verify("relation-admin-secret", "relation-admin-issuer", .admin, request.body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const body = try a.dupe(u8, self.response_body);
            errdefer a.free(body);
            const headers = try a.alloc(http_common.Header, 1);
            errdefer a.free(headers);
            const name = try a.dupe(u8, routes.Routes.raft_mutation_outcome_header);
            errdefer a.free(name);
            headers[0] = .{ .name = name, .value = try a.dupe(u8, self.outcome) };
            return .{ .status = self.response_status, .body = body, .headers = headers };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("relation-admin-secret", "relation-admin-issuer");
    const table: @import("table_manager.zig").TableRecord = .{ .table_id = 7, .name = "physical" };
    const call: @import("../system_catalog/server_call.zig").Call = .{ .relation_replace = .{
        .guard = .{ .target = .{ .name = "idx" }, .logical_table = "logical", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .index }, .incarnation = @splat(1) },
        .expected = table,
        .replacement = table,
    } };
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true };
    try std.testing.expectError(error.Forbidden, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, false));
    try std.testing.expectError(error.InvalidCatalogMutation, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectError(error.ExtensionOwnedObject, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
    executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    executor.response_status = 409;
    executor.response_body = "ResolverCurationConflict";
    try std.testing.expectError(error.ResolverCurationConflict, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
    try std.testing.expectEqual(@as(u16, 409), system_catalog.httpStatus(error.ResolverCurationConflict));
    try std.testing.expectEqual(@as(u16, 405), system_catalog.httpStatus(error.ExtensionOwnedObject));
    try std.testing.expectEqual(@as(u16, 426), system_catalog.httpStatus(error.TableTopologyUpgradeRequired));
    try std.testing.expectEqual(@as(u16, 503), system_catalog.httpStatus(error.CatalogPublicationProofPending));
}

test "system catalog SQL view catalog forwarded rejections preserve exact identity without admitting ambiguous outcomes" {
    const alloc = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        response_status: u16 = 405,
        response_body: []const u8 = "ExtensionOwnedObject",
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try authority.verify("relation-admin-secret", "relation-admin-issuer", .admin, request.body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const body = try a.dupe(u8, self.response_body);
            errdefer a.free(body);
            const headers = try a.alloc(http_common.Header, 1);
            errdefer a.free(headers);
            const name = try a.dupe(u8, routes.Routes.raft_mutation_outcome_header);
            errdefer a.free(name);
            headers[0] = .{ .name = name, .value = try a.dupe(u8, self.outcome) };
            return .{ .status = self.response_status, .body = body, .headers = headers };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("relation-admin-secret", "relation-admin-issuer");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .sql_view_mutate = .{
        .expected_revision = 7,
        .mutation = .{ .target = .{ .table = "v" }, .operation = .{ .drop = .{ .expected = null, .if_exists = false, .cascade = false } } },
    } };
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true };
    inline for (.{ error.DatabaseNotEmpty, error.NamespaceNotEmpty, error.TablespaceInUse, error.ProtectedCatalogResource, error.UnsupportedOperation, error.SqlIndexNotFound, error.SqlConstraintNotFound, error.CatalogGenerationExhausted, error.SqlViewColumnRename, error.SqlViewColumnTypeChanged, error.SqlViewColumnDropped, error.SqlDependentObjectsExist, error.SqlViewCycle, error.SqlProgramLimitExceeded }) |err| {
        executor.response_status = system_catalog.httpStatus(err);
        executor.response_body = @errorName(err);
        executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
        try std.testing.expectError(err, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
        for ([_][]const u8{ routes.Routes.raft_mutation_outcome_unknown, routes.Routes.raft_mutation_outcome_committed }) |outcome| {
            executor.outcome = outcome;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalog("http://metadata.invalid", call, forwarding, true));
        }
    }
}

test "system catalog policy publication status preserves explicit absence without reclassifying policy conflicts" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        body: []const u8,
        status: u16 = 409,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            if (std.mem.indexOf(u8, request.body, "policy_publication_status") != null) {
                try std.testing.expect(request.header(@import("../api/internal_service_auth.zig").header_name) != null);
                try std.testing.expect(request.header(@import("../system_catalog/setting_authority.zig").header_name) == null or
                    request.header(@import("../system_catalog/setting_authority.zig").header_name).?.len == 0);
            }
            if (self.status != 200) return .{ .status = self.status, .body = try a.dupe(u8, self.body) };
            const headers = try a.alloc(http_common.Header, 2);
            errdefer a.free(headers);
            headers[0] = .{ .name = try a.dupe(u8, "x-antfly-catalog-metadata-group"), .value = try a.dupe(u8, "77") };
            headers[1] = .{ .name = try a.dupe(u8, "x-antfly-catalog-metadata-incarnation"), .value = try a.dupe(u8, "11111111111111111111111111111111") };
            return .{ .status = 200, .body = try a.dupe(u8, self.body), .headers = headers };
        }
    };
    var executor = Executor{ .body = "RowPolicyCatalogChanged" };
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withInternalServiceAuth("policy-status-service-secret-0123456789", "policy-status-test");
    try std.testing.expectError(error.RowPolicyCatalogChanged, client.readSystemCatalog("http://metadata.invalid", .{ .policy_publication_status = 7 }, 25, null));
    executor.status = 200;
    executor.body = "null";
    var absent = try client.readSystemCatalog("http://metadata.invalid", .{ .policy_publication_status = 7 }, 25, null);
    defer absent.deinit(alloc);
    try std.testing.expectEqualStrings("null", absent.body);
    executor.status = 409;
    executor.body = "CatalogGenerationChanged";
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", .{ .policy_publication_status = 7 }, 25, null));
    executor.body = "RowPolicyCatalogChanged";
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    try std.testing.expectError(error.SettingAuthorityUnavailable, client.readSystemCatalog("http://metadata.invalid", .{ .policy_publication_work = 0 }, 25, null));
}

test "system catalog FK decision preserves absent publication for initial-parent fallback" {
    const alloc = std.testing.allocator;
    const Executor = struct {
        body: []const u8,
        status: u16 = 409,
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            return .{ .status = self.status, .body = try a.dupe(u8, self.body) };
        }
    };
    var executor = Executor{ .body = "GenerationPublicationNotFound" };
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("fk-decision-test-secret", "fk-decision-test");
    const decision: @import("../system_catalog/server_call.zig").Call = .{ .fk_generation_publication_decision = .{
        .plan_id = @splat(1),
        .parent_table_id = 1,
        .parent_group_id = 2,
        .child_table_id = 3,
        .child_table_name = "child",
        .action = .stage,
    } };
    try std.testing.expectError(error.GenerationPublicationNotFound, client.readSystemCatalog("http://metadata.invalid", decision, 25, null));
    executor.body = "GenerationPublicationChanged";
    try std.testing.expectError(error.GenerationPublicationChanged, client.readSystemCatalog("http://metadata.invalid", decision, 25, null));
    executor.body = "CatalogGenerationChanged";
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", decision, 25, null));
    executor.body = "GenerationPublicationChanged";
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.body = "GenerationPublicationNotFound";
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.status = 400;
    executor.body = "InvalidGenerationPublication";
    try std.testing.expectError(error.InvalidGenerationPublication, client.readSystemCatalog("http://metadata.invalid", decision, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
}

test "system catalog hidden FK prepare preserves definite naming diagnostics" {
    const a = std.testing.allocator;
    const Executor = struct {
        status: u16 = 409,
        body: []const u8 = "SqlIndexAlreadyExists",
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("fk-name-test-secret", "fk-name-test");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .fk_initial_create_prepare = .{
        .namespace_id = 2,
        .logical_name = "t",
        .candidate = .{ .table_id = 0, .name = "", .schema_json = "{}" },
        .generated_constraint_names = &.{"anonymous"},
    } };
    try std.testing.expectError(error.SqlIndexAlreadyExists, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    executor.body = "SqlConstraintAlreadyExists";
    try std.testing.expectError(error.SqlConstraintAlreadyExists, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectError(error.CatalogGenerationChanged, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.status = 400;
    executor.body = "ProgramLimitExceeded";
    try std.testing.expectError(error.ProgramLimitExceeded, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    executor.status = 503;
    executor.body = "CatalogOccupancyNotReady";
    try std.testing.expectError(error.CatalogOccupancyNotReady, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    const addition: @import("../system_catalog/server_call.zig").Call = .{ .constraint_name_prepare = .{
        .guard = .{ .target = .{ .name = "t" }, .logical_table = "t", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(1) },
        .fragment_json = "{}",
        .generated_name = "anonymous",
    } };
    try std.testing.expectError(error.CatalogOccupancyNotReady, client.readSystemCatalog("http://metadata.invalid", addition, 25, null));
    executor.status = 409;
    executor.body = "SqlIndexAlreadyExists";
    try std.testing.expectError(error.SqlIndexAlreadyExists, client.readSystemCatalog("http://metadata.invalid", addition, 25, null));
    const check: @import("../system_catalog/server_call.zig").Call = .{ .constraint_name_check = .{ .guard = addition.constraint_name_prepare.guard, .schema_json = "{}" } };
    try std.testing.expectError(error.SqlIndexAlreadyExists, client.readSystemCatalog("http://metadata.invalid", check, 25, null));
    executor.status = 405;
    executor.body = "ExtensionOwnedObject";
    for ([_]@import("../system_catalog/server_call.zig").Call{ call, addition, check }) |request| {
        try std.testing.expectError(error.ExtensionOwnedObject, client.readSystemCatalog("http://metadata.invalid", request, 25, null));
    }
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.body = "other service rejected this method";
    try std.testing.expectError(error.RemoteUnavailable, client.readSystemCatalog("http://metadata.invalid", check, 25, null));
}

test "system catalog initial FK retirement page requires a store-bound transport" {
    const Executor = struct {
        calls: usize = 0,
        fn execute(ptr: *anyopaque, _: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return error.UnexpectedRetirementRequest;
        }
    };
    var executor = Executor{};
    var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("retirement-read-test-secret", "retirement-read-test");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .fk_initial_retirement_page = .{ .store_id = 13, .limit = 1 } };
    try std.testing.expectError(error.InitialFkRetirementNotActivated, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectEqual(@as(usize, 0), executor.calls);
}

test "metadata table topology protocol requires a statement header even if the body claims support" {
    const Executor = struct {
        fn execute(_: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.status));
            return .{ .status = 200, .body = try alloc.dupe(u8,
                \\{"metadata_group_id":9,"table_topology_protocol_version":65535,"statement_decoder":true}
            ) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const peer = try client.fetchTableTopologyProtocolStatusWithBudget("http://metadata.invalid", .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s });
    try std.testing.expectEqual(65535, peer.table_topology_protocol_version);
    try std.testing.expect(!peer.statement_decoder);
}

test "metadata mutation topology avoids diagnostics and owns parsed roles across compatibility fallback" {
    const a = std.testing.allocator;
    const Executor = struct {
        missing: bool,
        status_code: u16 = 200,
        compact_calls: usize = 0,
        diagnostic_calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (std.mem.endsWith(u8, request.uri, routes.Routes.runtime_topology)) {
                self.compact_calls += 1;
                if (self.missing) return .{ .status = 404, .body = try alloc.dupe(u8, "missing") };
            } else {
                try std.testing.expect(self.missing);
                try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.status));
                self.diagnostic_calls += 1;
            }
            return .{ .status = self.status_code, .body = try alloc.dupe(u8,
                \\{"metadata_group_id":9,"metadata_incarnation":"11111111111111111111111111111111","metadata_raft_local_node_id":2,"metadata_raft_role":"le\u0061der","metadata_raft_leader_id":2,"unrelated_diagnostics":[1,2,3]}
            ) };
        }
    };
    for ([_]bool{ false, true }) |missing| {
        var executor = Executor{ .missing = missing };
        var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
        const result = try client.fetchMutationTopologyWithBudget("http://metadata.invalid", .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s });
        try std.testing.expectEqualStrings("leader", result.metadata_raft_role);
        try std.testing.expectEqual(@as(u64, 2), result.metadata_raft_leader_id.?);
        try std.testing.expectEqual(@as(usize, 1), executor.compact_calls);
        try std.testing.expectEqual(@as(usize, @intFromBool(missing)), executor.diagnostic_calls);
    }
    var unavailable = Executor{ .missing = false, .status_code = 503 };
    var client = MetadataHttpClient.init(a, .{ .ptr = &unavailable, .vtable = &.{ .execute = Executor.execute } });
    try std.testing.expectError(error.UnexpectedHttpStatus, client.fetchMutationTopologyWithBudget("http://metadata.invalid", .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s }));
    try std.testing.expectEqual(@as(usize, 0), unavailable.diagnostic_calls);
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

test "table retirement manifest HTTP reads bind authority incarnation response limits and typed diagnostics" {
    const a = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        status: u16 = 200,
        body: []const u8 = "{}",
        incarnation: []const u8 = "11111111111111111111111111111111",
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            try std.testing.expectEqual(@as(?usize, @import("retirement/table/manifest.zig").max_bytes), request.max_response_bytes);
            try authority.verify("retirement-secret", "retirement", .admin, request.body, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const headers = try alloc.alloc(http_common.Header, 2);
            var initialized: usize = 0;
            errdefer {
                for (headers[0..initialized]) |*header| header.deinit(alloc);
                alloc.free(headers);
            }
            const names = [_][]const u8{ "x-antfly-catalog-metadata-group", "x-antfly-catalog-metadata-incarnation" };
            const values = [_][]const u8{ "41", self.incarnation };
            for (headers, names, values) |*header, name, value| {
                const owned_name = try alloc.dupe(u8, name);
                errdefer alloc.free(owned_name);
                header.* = .{ .name = owned_name, .value = try alloc.dupe(u8, value) };
                initialized += 1;
            }
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body), .headers = headers };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const call: @import("../system_catalog/server_call.zig").Call = .{ .table_retirement_prepare = .{
        .target = .{ .name = "roots" },
        .logical_table = "roots",
        .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table },
        .incarnation = @splat(0x11),
    } };
    try std.testing.expectError(error.SettingAuthorityUnavailable, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectEqual(@as(usize, 0), executor.calls);
    _ = client.withSettingAuthority("retirement-secret", "retirement");
    {
        var response = try client.readSystemCatalog("http://metadata.invalid", call, 25, null);
        defer response.deinit(a);
        try std.testing.expectEqual(@as(u64, 41), response.metadata_group_id);
    }
    executor.incarnation = "22222222222222222222222222222222";
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    inline for (.{ error.CatalogOccupancyNotReady, error.TableTransitionActive, error.SqlProgramLimitExceeded, error.ExtensionOwnedObject }) |err| {
        executor.status = system_catalog.httpStatus(err);
        executor.body = @errorName(err);
        try std.testing.expectError(err, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    }
    try std.testing.expectEqual(@as(usize, 6), executor.calls);
}

test "SQL command fence remains bound to the authenticated internal HTTP body" {
    const a = std.testing.allocator;
    const calls = @import("../system_catalog/server_call.zig");
    const authority = @import("../system_catalog/setting_authority.zig");
    const fence: @import("../system_catalog/command_fence.zig").Fence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .principal = @splat(5), .database = 1, .standalone = false };
    const Executor = struct {
        expected: @TypeOf(fence),
        calls: usize = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            const now = @as(i64, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)));
            const grant = request.header(authority.header_name) orelse return error.TestUnexpectedResult;
            try authority.verify("scope-test-secret", "scope-test", .admin, request.body, now, grant);
            var parsed = try std.json.parseFromSlice(calls.Call, alloc, request.body, .{});
            defer parsed.deinit();
            try std.testing.expectEqualDeep(self.expected, parsed.value.sql_sequence_mutate.admission.command_fence.?);
            parsed.value.sql_sequence_mutate.admission.command_fence.?.command.executor = @splat(9);
            const substituted = try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
            defer alloc.free(substituted);
            try std.testing.expectError(error.Forbidden, authority.verify("scope-test-secret", "scope-test", .admin, substituted, now, grant));
            const headers = try alloc.alloc(http_common.Header, 1);
            errdefer alloc.free(headers);
            const name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header);
            errdefer alloc.free(name);
            headers[0] = .{ .name = name, .value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed) };
            return .{ .status = 200, .body = try alloc.dupe(u8, "{}"), .headers = headers };
        }
    };
    var executor: Executor = .{ .expected = fence };
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("scope-test-secret", "scope-test");
    const call: calls.Call = .{ .sql_sequence_mutate = .{ .admission = .{ .nonce = @splat(6), .head = 0, .command_fence = fence }, .incarnation = @splat(1), .target = .{ .table = "s" }, .namespace_id = 2, .operation = .{ .create = .{ .options = .{} } } } };
    const response = try client.forwardSystemCatalog("http://metadata.invalid", call, .{ .remaining_ms = 25, .forwards_remaining = 2, .campaign_allowed = true }, true);
    defer a.free(response);
    try std.testing.expectEqualStrings("{}", response);
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
}

test "SQL pgwire native metadata system catalog mutation distinguishes pre-dispatch rejection from an ambiguous response" {
    const a = std.testing.allocator;
    const Executor = struct {
        status: u16 = 503,
        body: []const u8 = "{\"error\":\"REQUEST_DISPATCH_UNAVAILABLE\",\"message\":\"request was not dispatched\"}",

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.body.len > request.responseLimit(4096)) return error.ResponseTooLarge;
            if (self.status == 200) {
                const headers = try alloc.alloc(http_common.Header, 1);
                errdefer alloc.free(headers);
                const name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header);
                errdefer alloc.free(name);
                const value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed);
                errdefer alloc.free(value);
                headers[0] = .{ .name = name, .value = value };
                return .{ .status = self.status, .body = try alloc.dupe(u8, self.body), .headers = headers };
            }
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("sequence-test-secret", "sequence-test");
    const input: @import("../system_catalog/server_call.zig").Call = .{ .sql_sequence_mutate = .{
        .admission = .{ .nonce = @splat(1), .head = 0 },
        .incarnation = @splat(2),
        .target = .{ .table = "counter" },
        .namespace_id = 2,
        .operation = .{ .create = .{ .options = .{} } },
    } };
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 0, .campaign_allowed = false };
    var submitted = false;
    try std.testing.expectError(error.RaftMutationRequestNotSent, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    try std.testing.expect(!submitted);
    const compare: @import("../system_catalog/server_call.zig").Call = .{ .transaction_session_compare = .{
        .identity = .{ .group = 1, .incarnation = @splat('1') },
        .frame = "c2Vzc2lvbg",
    } };
    try std.testing.expectError(error.RaftMutationRequestNotSent, client.forwardSystemCatalogObserved("http://owner", compare, forwarding, true, &submitted));
    try std.testing.expect(!submitted);
    executor.status = 500;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", compare, forwarding, true, &submitted));
    try std.testing.expect(submitted);
    submitted = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    try std.testing.expect(submitted);
    // The larger transport allowance must not enlarge a successful reply.
    executor = .{ .status = 200, .body = &@as([65]u8, @splat(120)) };
    submitted = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", compare, forwarding, true, &submitted));
    try std.testing.expect(submitted);
    executor = .{ .body = "service unavailable" };
    submitted = false;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    try std.testing.expect(submitted);
}

test "SQL policy publication HTTP preserves definite native refusal only with nonadmission evidence" {
    const a = std.testing.allocator;
    const Executor = struct {
        outcome: ?[]const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        calls: usize = 0,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            const headers = try alloc.alloc(http_common.Header, if (self.outcome != null) 1 else 0);
            errdefer alloc.free(headers);
            if (self.outcome) |outcome| headers[0] = .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, outcome) };
            return .{ .status = 426, .headers = headers, .body = try alloc.dupe(u8, "RowPolicyUnsupported") };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("policy-test-secret", "policy-test");
    const input: @import("../system_catalog/server_call.zig").Call = .{ .policy_publication_begin = .{ .table_id = 7, .enable = true, .expected_revision = 3 } };
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 0, .campaign_allowed = false };
    var submitted = false;
    try std.testing.expectError(error.RowPolicyUnsupported, client.forwardSystemCatalogWithControl("http://owner", input, forwarding, true, .{ .submitted = &submitted }));
    try std.testing.expect(!submitted);
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogWithControl("http://owner", input, forwarding, true, .{ .submitted = &submitted }));
    try std.testing.expect(submitted);
    submitted = false;
    executor.outcome = routes.Routes.raft_mutation_outcome_committed;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogWithControl("http://owner", input, forwarding, true, .{ .submitted = &submitted }));
    try std.testing.expect(submitted);
    submitted = false;
    executor.outcome = null;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, client.forwardSystemCatalogWithControl("http://owner", input, forwarding, true, .{ .submitted = &submitted }));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 4), executor.calls);
}

test "SQL pgwire native metadata RPC preserves explicit submission evidence" {
    const a = std.testing.allocator;
    const Executor = struct {
        outcome: []const u8,
        status: u16 = 503,
        body: []const u8 = "{}",
        disconnected: bool = false,
        timeout_ms: u32 = 0,
        owner_ms: u32 = 0,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const fixture: *@This() = @ptrCast(@alignCast(ptr));
            fixture.timeout_ms = request.timeout_ms.?;
            fixture.owner_ms = try std.fmt.parseInt(u32, request.header(routes.Routes.raft_mutation_remaining_ms_header).?, 10);
            if (fixture.disconnected) {
                request.delivery_tracker.?.markNotSent();
                return error.ConnectionRefused;
            }
            if (fixture.body.len > request.responseLimit(4096)) return error.ResponseTooLarge;
            const headers = try alloc.alloc(http_common.Header, 1);
            headers[0] = .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, fixture.outcome) };
            return .{ .status = fixture.status, .headers = headers, .body = try alloc.dupe(u8, fixture.body) };
        }
    };
    var fixture: Executor = .{ .outcome = routes.Routes.raft_mutation_outcome_not_proposed };
    var client = MetadataHttpClient.init(a, .{ .ptr = &fixture, .vtable = &.{ .execute = Executor.execute } });
    const input: @import("../system_catalog/server_call.zig").Call = .{ .mutate = .{ .mutation = .{ .action = .create, .kind = .database, .name = "evidence" } } };
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 0, .campaign_allowed = false };
    var submitted = false;
    var expired = forwarding;
    expired.remaining_ms = 0;
    try std.testing.expectError(error.Timeout, client.forwardSystemCatalogObserved("http://owner", input, expired, false, &submitted));
    try std.testing.expect(!submitted and fixture.timeout_ms == 0);
    try std.testing.expectError(error.NotLeader, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try std.testing.expect(!submitted);
    // Only the owner outcome distinguishes a failed compare read from a
    // lost post-proposal observation with the very same HTTP status and body.
    _ = client.withSettingAuthority("session-test-secret", "session-test");
    const compare: @import("../system_catalog/server_call.zig").Call = .{ .transaction_session_compare = .{
        .identity = .{ .group = 1, .incarnation = @splat('1') },
        .frame = "c2Vzc2lvbg",
    } };
    fixture.body = @errorName(error.MetadataSnapshotUnavailable);
    try std.testing.expectError(error.NotLeader, client.forwardSystemCatalogObserved("http://owner", compare, forwarding, true, &submitted));
    try std.testing.expect(!submitted);
    fixture.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", compare, forwarding, true, &submitted));
    try std.testing.expect(submitted);
    submitted = false;
    fixture.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    fixture.status = system_catalog.httpStatus(error.ConstraintRetirementRequired);
    try std.testing.expectEqual(@as(u16, 409), fixture.status);
    fixture.body = "ConstraintRetirementRequired";
    const drop: @import("../system_catalog/server_call.zig").Call = .{ .mutate = .{ .mutation = .{ .action = .drop, .kind = .table, .name = "retained" } } };
    try std.testing.expectError(error.ConstraintRetirementRequired, client.forwardSystemCatalogObserved("http://owner", drop, forwarding, false, &submitted));
    try std.testing.expect(!submitted);
    fixture.status = 503;
    fixture.body = routes.Routes.mutation_not_applied_message;
    fixture.outcome = routes.Routes.raft_mutation_outcome_not_applied;
    try std.testing.expectError(error.MetadataMutationNotApplied, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try std.testing.expect(!submitted);
    // The cohort success limit is only 16 bytes. A truncated 503 loses
    // the owner's definitive refusal, but its text alone proves nothing.
    const cohort: @import("../system_catalog/server_call.zig").Call = .{ .backup_cohort_write = .{ .job_id = 7, .expected_revision = 0, .value = "{}" } };
    try std.testing.expectEqual(@as(?usize, 16), catalogResponseLimit(cohort));
    for ([_]@TypeOf(input){ cohort, compare }) |call| {
        fixture.status = 503;
        fixture.outcome = routes.Routes.raft_mutation_outcome_not_applied;
        fixture.body = routes.Routes.mutation_not_applied_message;
        try std.testing.expectError(error.MetadataMutationNotApplied, client.forwardSystemCatalogObserved("http://owner", call, forwarding, true, &submitted));
        try std.testing.expect(fixture.timeout_ms > 0 and fixture.timeout_ms <= forwarding.remaining_ms);
        try std.testing.expectEqual(lifecycleOwnerBudget(fixture.timeout_ms), fixture.owner_ms);
        try std.testing.expect(fixture.owner_ms < fixture.timeout_ms);
        try std.testing.expect(!submitted);
        fixture.outcome = routes.Routes.raft_mutation_outcome_unknown;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", call, forwarding, true, &submitted));
        try std.testing.expect(submitted);
        submitted = false;
        fixture.status = 413;
        fixture.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
        fixture.body = routes.Routes.topology_command_too_large_message;
        try std.testing.expectError(error.CatalogCommandTooLarge, client.forwardSystemCatalogObserved("http://owner", call, forwarding, true, &submitted));
        try std.testing.expect(!submitted);
    }
    inline for (.{ error.InvalidBackupCohort, error.BackupCohortChanged }, .{ 400, 409 }) |refusal, status| {
        fixture.status = status;
        fixture.body = @errorName(refusal);
        fixture.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
        try std.testing.expectError(refusal, client.forwardSystemCatalogObserved("http://owner", cohort, forwarding, true, &submitted));
        try std.testing.expect(!submitted);
        fixture.outcome = routes.Routes.raft_mutation_outcome_unknown;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", cohort, forwarding, true, &submitted));
        try std.testing.expect(submitted);
        submitted = false;
    }
    fixture.status = 200;
    fixture.outcome = routes.Routes.raft_mutation_outcome_committed;
    fixture.body = "0123456789abcdef0";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", cohort, forwarding, true, &submitted));
    try std.testing.expect(submitted);
    submitted = false;
    fixture.body = "true";
    const accepted = try client.forwardSystemCatalogObserved("http://owner", cohort, forwarding, true, &submitted);
    defer a.free(accepted);
    try std.testing.expectEqualStrings("true", accepted);
    try std.testing.expect(submitted);
    submitted = false;
    const edit: @import("../system_catalog/server_call.zig").Call = .{ .resolver_authority_mutate = .{ .table_id = 1, .schema = @splat(0), .catalog_revision = 4 } };
    fixture.status = 409;
    inline for (.{ error.CatalogGenerationChanged, error.ResolverCurationConflict }) |conflict| {
        fixture.body = @errorName(conflict);
        fixture.outcome = routes.Routes.raft_mutation_outcome_not_applied;
        try std.testing.expectError(conflict, client.forwardSystemCatalogObserved("http://owner", edit, forwarding, false, &submitted));
        try std.testing.expect(!submitted);
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
        try std.testing.expect(submitted);
        submitted = false;
        fixture.outcome = routes.Routes.raft_mutation_outcome_unknown;
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", edit, forwarding, false, &submitted));
        try std.testing.expect(submitted);
        submitted = false;
    }
    fixture.status = 500;
    fixture.body = "MetadataMutationNotApplied";
    fixture.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
    try std.testing.expectError(error.MetadataMutationNotApplied, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try std.testing.expect(!submitted);
    fixture.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try std.testing.expect(submitted);
    submitted = false;
    fixture.disconnected = true;
    try std.testing.expectError(error.RaftMutationRequestNotSent, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try std.testing.expect(!submitted);
    fixture.disconnected = false;
    fixture.status = 200;
    fixture.outcome = routes.Routes.raft_mutation_outcome_committed;
    const response = try client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted);
    defer a.free(response);
    try std.testing.expect(submitted);
}

test "SQL command fence catalog preparation preserves definite naming diagnostics before submission" {
    const a = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        status: u16 = 400,
        body: []const u8 = "UndefinedColumn",
        calls: usize = 0,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(.POST, request.method);
            try std.testing.expect(std.mem.endsWith(u8, request.uri, "/internal/v1/system-catalog"));
            try authority.verify("prepared-relation-secret", "prepared-relation", .admin, request.body, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body), .headers = &.{} };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("prepared-relation-secret", "prepared-relation");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .sql_catalog_prepare = .{ .request = .{ .mutation = .{ .kind = .table, .action = .comment, .name = "rows" } }, .nonce = @splat(1) } };
    inline for (.{ error.UndefinedColumn, error.SqlConstraintNotFound, error.SqlIndexNotFound, error.CatalogGenerationExhausted, error.ExtensionOwnedObject, error.ForeignKeyValidationRequired, error.ConstraintRetirementRequired, error.TableTransitionActive }) |err| {
        executor.status = system_catalog.httpStatus(err);
        executor.body = @errorName(err);
        try std.testing.expectError(err, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    }
    executor.status = 400;
    executor.body = "SqlConstraintNotFound";
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    executor.body = "undefinedcolumn";
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", call, 25, null));
    try std.testing.expectEqual(@as(usize, 10), executor.calls);
}

test "SQL scope retirement HTTP submission preserves definite conflicts and never replays unknown delivery" {
    const a = std.testing.allocator;
    const Executor = struct {
        calls: usize = 0,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        response_status: u16 = 409,
        response_body: []const u8 = "ScopeRetirementChanged",
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.internal_scope_retirement));
            try std.testing.expectEqualStrings("application/octet-stream", request.content_type orelse "");
            // Keep the return path inside the five-second transport budget.
            // An assertion inside the executor otherwise looks like lost delivery.
            try std.testing.expectEqualStrings("4750", request.header(routes.Routes.raft_mutation_remaining_ms_header).?);
            try std.testing.expectEqual(@as(?u32, 5000), request.timeout_ms);
            const body = try alloc.dupe(u8, self.response_body);
            errdefer alloc.free(body);
            const headers = try alloc.alloc(http_common.Header, 1);
            errdefer alloc.free(headers);
            const name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header);
            errdefer alloc.free(name);
            headers[0] = .{ .name = name, .value = try alloc.dupe(u8, self.outcome) };
            return .{ .status = self.response_status, .body = body, .headers = headers };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    var delivery: http_common.RequestDeliveryTracker = .{};
    inline for (.{ error.ScopeRetirementChanged, error.InvalidScopeRetirement, error.CatalogGenerationChanged, error.TableTransitionActive, error.SequenceAdmissionConflict }) |err| {
        executor.response_status = system_catalog.httpStatus(err);
        executor.response_body = @errorName(err);
        executor.outcome = routes.Routes.raft_mutation_outcome_not_proposed;
        const before = executor.calls;
        try std.testing.expectError(err, client.executeLifecycleSubmission("http://metadata.invalid", routes.Routes.internal_scope_retirement, "scope-command", "grant", 20000, null, &delivery, 16384, null));
        try std.testing.expectEqual(before + 1, executor.calls);
        inline for (.{ routes.Routes.raft_mutation_outcome_unknown, routes.Routes.raft_mutation_outcome_committed }) |outcome| {
            executor.outcome = outcome;
            const previous = executor.calls;
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.executeLifecycleSubmission("http://metadata.invalid", routes.Routes.internal_scope_retirement, "scope-command", "grant", 20000, null, &delivery, 16384, null));
            try std.testing.expectEqual(previous + 1, executor.calls);
        }
    }
}

test "SQL scope retirement population HTTP controls never replay unknown delivery and bind exact administrative bodies" {
    const a = std.testing.allocator;
    const wire = @import("query_population_job.zig");
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        calls: usize = 0,
        mode: enum { lost, not_sent, rejected } = .lost,
        rejection: anyerror = error.IdempotencyConflict,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, routes.Routes.internal_query_population_job));
            try std.testing.expectEqualStrings("application/octet-stream", request.content_type.?);
            try std.testing.expectEqualStrings("0", request.header(routes.Routes.raft_mutation_forwards_remaining_header).?);
            try std.testing.expectEqualStrings("false", request.header(routes.Routes.raft_mutation_campaign_allowed_header).?);
            try authority.verify("population-fixture", "cluster-fixture", .admin, request.body, @intCast(@divFloor(platform_time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name).?);
            switch (self.mode) {
                .lost => return error.Timeout,
                .not_sent => {
                    request.delivery_tracker.?.markNotSent();
                    return error.ConnectionRefused;
                },
                .rejected => {
                    const body = try alloc.dupe(u8, @errorName(self.rejection));
                    errdefer alloc.free(body);
                    const headers = try alloc.alloc(http_common.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header);
                    errdefer alloc.free(name);
                    headers[0] = .{ .name = name, .value = try alloc.dupe(u8, self.outcome) };
                    return .{ .status = system_catalog.httpStatus(self.rejection), .body = body, .headers = headers };
                },
            }
        }
    };
    const ref: wire.Reference = .{ .job_id = try @import("../api/restore_jobs.zig").jobIdForIdempotency(a, "population", "capture"), .namespace = "population", .key = "capture", .fingerprint = &@as([64]u8, @splat('a')), .plan_digest = @splat(1) };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("population-fixture", "cluster-fixture");
    const request: wire.Request = .{ .cancel = ref };
    var submitted = false;
    try std.testing.expectError(error.Forbidden, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, false, .{}));
    try std.testing.expectEqual(@as(usize, 0), executor.calls);
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, true, .{ .submitted = &submitted }));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    submitted = false;
    executor.mode = .not_sent;
    try std.testing.expectError(error.RaftMutationRequestNotSent, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, true, .{ .submitted = &submitted }));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor.mode = .rejected;
    try std.testing.expectError(error.IdempotencyConflict, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, true, .{ .submitted = &submitted }));
    try std.testing.expect(!submitted);
    try std.testing.expectEqual(@as(usize, 3), executor.calls);
    executor.rejection = error.StoredDestinationAuthorizationRevoked;
    try std.testing.expectError(error.StoredDestinationAuthorizationRevoked, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, true, .{ .submitted = &submitted }));
    try std.testing.expect(!submitted);
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.submitQueryPopulationJob("http://metadata.invalid", request, 1000, true, .{ .submitted = &submitted }));
    try std.testing.expect(submitted);
    try std.testing.expectEqual(@as(usize, 5), executor.calls);
}

test "metadata changefeed state transport validates replies and never replays uncertain writes" {
    const a = std.testing.allocator;
    const feeds = @import("../api/changefeed_metadata.zig");
    const Executor = struct {
        calls: usize = 0,
        lost_reply: bool = false,
        duplicate_outcome: bool = false,
        status: u16 = 200,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_committed,
        body: []const u8 = "{\"version\":1,\"action\":\"mutate\",\"metadata_group_id\":77,\"metadata_incarnation\":\"11111111111111111111111111111111\"}",
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.lost_reply) return error.Timeout;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, feeds.path));
            try std.testing.expectEqual(feeds.max_wire_bytes, request.max_response_bytes.?);
            try std.testing.expect(request.header(routes.routing_remaining_ms_header) != null);
            var parsed = try feeds.parseRequest(alloc, request.body);
            defer parsed.deinit();
            const headers = try alloc.alloc(http_common.Header, if (self.duplicate_outcome) 2 else 1);
            headers[0] = .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, self.outcome) };
            if (self.duplicate_outcome) headers[1] = .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_not_proposed) };
            return .{ .status = self.status, .headers = headers, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const input: feeds.Request = .{ .action = .mutate, .write = "{}", .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".* };
    var reply = try client.accessChangefeedState("http://metadata.invalid", input, .{});
    reply.deinit();
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor.outcome = routes.Routes.raft_mutation_outcome_committed;
    executor.body = "{\"version\":1,\"action\":\"authority\",\"metadata_group_id\":77,\"metadata_incarnation\":\"11111111111111111111111111111111\"}";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 3), executor.calls);
    var authority = try client.accessChangefeedState("http://metadata.invalid", .{ .action = .authority, .metadata_group_id = input.metadata_group_id, .metadata_incarnation = input.metadata_incarnation }, .{});
    defer authority.deinit();
    try std.testing.expect(authority.value.authority == null);
    try std.testing.expectError(error.InvalidChangefeed, client.accessChangefeedState("http://metadata.invalid", .{ .action = .authority, .id = @splat(1), .metadata_group_id = input.metadata_group_id, .metadata_incarnation = input.metadata_incarnation }, .{}));
    try std.testing.expectEqual(@as(usize, 4), executor.calls);
    executor.lost_reply = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 5), executor.calls);
    executor.lost_reply = false;
    executor.outcome = "";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 6), executor.calls);
    executor.body = (Executor{}).body;
    executor.outcome = routes.Routes.raft_mutation_outcome_committed;
    executor.duplicate_outcome = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 7), executor.calls);
    executor.duplicate_outcome = false;
    executor.status = 503;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessChangefeedState("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 8), executor.calls);
}

test "managed checkpoint activation change uses an admin grant and preserves proposal uncertainty" {
    const t = std.testing;
    const a = t.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        expected: []const u8,
        calls: usize = 0,
        outcome: []const u8 = routes.Routes.raft_mutation_outcome_not_proposed,
        body: []const u8 = "CheckpointActivationChanged",

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try t.expectEqualStrings("http://owner/internal/v1/system-catalog", request.uri);
            try t.expectEqual(@import("managed_checkpoint_change.zig").Progress.max_wire_bytes, request.responseLimit(1 << 20));
            try t.expectEqualSlices(u8, self.expected, request.body);
            const now = @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s);
            try authority.verify("checkpoint-secret", "checkpoint-issuer", .admin, request.body, @intCast(now), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            const headers = try alloc.alloc(http_common.Header, 1);
            headers[0] = .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, self.outcome) };
            return .{ .status = 409, .headers = headers, .body = try alloc.dupe(u8, self.body) };
        }
    };
    const input: @import("../system_catalog/server_call.zig").Call = .{ .change_managed_checkpoint = "{\"approve\":{}}" };
    const expected = try std.json.Stringify.valueAlloc(a, input, .{});
    defer a.free(expected);
    var executor: Executor = .{ .expected = expected };
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("checkpoint-secret", "checkpoint-issuer");
    const forwarding: raft_mutation_forwarding.Context = .{ .remaining_ms = 1000, .forwards_remaining = 0, .campaign_allowed = false };
    var submitted = false;
    try t.expectError(error.Forbidden, client.forwardSystemCatalogObserved("http://owner", input, forwarding, false, &submitted));
    try t.expectEqual(0, executor.calls);
    try t.expectError(error.CheckpointActivationChanged, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    executor.body = "StoreRootEnrollmentChanged";
    try t.expectError(error.StoreRootEnrollmentChanged, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    try t.expect(!submitted);
    executor.outcome = routes.Routes.raft_mutation_outcome_unknown;
    try t.expectError(error.MetadataMutationOutcomeUnknown, client.forwardSystemCatalogObserved("http://owner", input, forwarding, true, &submitted));
    try t.expect(submitted);
    try t.expectEqual(3, executor.calls);
}

test "managed checkpoint authority retains the ordinary wire shape and rejects foreign metadata" {
    const a = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        metadata_group: []const u8 = "21",
        incarnation: []const u8 = "0123456789abcdef0123456789abcdef",
        discovery: bool = false,
        transfer: bool = false,
        handoff: bool = false,
        assignment: bool = false,
        preview: bool = false,

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const now = @divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s);
            try authority.verify("checkpoint-secret", "checkpoint-issuer", .admin, request.body, @intCast(now), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            try std.testing.expectEqual(self.discovery, std.mem.indexOf(u8, request.body, "include_activation_intent") != null);
            try std.testing.expectEqual(self.transfer, std.mem.indexOf(u8, request.body, "include_transfer_binding") != null);
            try std.testing.expectEqual(self.handoff, std.mem.indexOf(u8, request.body, "\"handoff\"") != null);
            try std.testing.expectEqual(self.assignment, std.mem.indexOf(u8, request.body, "\"assignment\"") != null);
            try std.testing.expectEqual(self.preview, std.mem.indexOf(u8, request.body, "\"preview\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, request.body, "\"activation\"") == null);

            const headers = try alloc.alloc(http_common.Header, 2);
            headers[0] = .{ .name = try alloc.dupe(u8, "x-antfly-catalog-metadata-group"), .value = try alloc.dupe(u8, self.metadata_group) };
            headers[1] = .{ .name = try alloc.dupe(u8, "x-antfly-catalog-metadata-incarnation"), .value = try alloc.dupe(u8, self.incarnation) };
            return .{ .status = 200, .headers = headers, .body = try alloc.dupe(u8, "{}") };
        }
    };
    const Call = @import("../system_catalog/server_call.zig").Call;
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    client.setting_authority_secret = "checkpoint-secret";
    client.setting_authority_issuer = "checkpoint-issuer";
    var input: Call = .{ .managed_checkpoint_authority = .{
        .ticket = .{
            .identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 7, .store_id = 8, .root_incarnation = 17, .public_key = @splat(6) },
            .metadata_group = 21,
            .range_group = 401,
            .reporter = 1,
        },
        .peer = 9,
        .cohort = @splat(3),
    } };
    const reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    reply.deinit(a);
    const policy = @import("managed_checkpoint_policy.zig");
    try std.testing.expectEqual(@as(?usize, policy.Authority.max_wire_bytes), catalogResponseLimit(input));
    executor.transfer = true;
    input.managed_checkpoint_authority.include_transfer_binding = true;
    try std.testing.expectEqual(@as(?usize, policy.TransferAuthority.max_wire_bytes), catalogResponseLimit(input));
    const transfer_reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    transfer_reply.deinit(a);
    executor.transfer = false;
    input.managed_checkpoint_authority.include_transfer_binding = null;
    executor.handoff = true;
    input.managed_checkpoint_authority.handoff = .{ .terminal = .{
        .published = .{
            .scope = .{ .metadata_incarnation = input.managed_checkpoint_authority.ticket.identity.metadata_incarnation, .data_group = 401 },
            .revision = 7,
            .cohort = @splat(3),
        },
        .checksum = @splat(9),
    } };
    try std.testing.expectEqual(@as(?usize, @import("managed_checkpoint_handoff.zig").max_wire_bytes), catalogResponseLimit(input));
    const handoff_reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    handoff_reply.deinit(a);
    executor.assignment = true;
    input.managed_checkpoint_authority.assignment = @splat(8);
    input.managed_checkpoint_authority.handoff.?.terminal.operation = @splat(8);
    try std.testing.expectEqual(@as(?usize, @import("managed_checkpoint_handoff.zig").max_wire_bytes), catalogResponseLimit(input));
    const prior_reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    prior_reply.deinit(a);
    executor.handoff = false;
    input.managed_checkpoint_authority.handoff = null;
    try std.testing.expectEqual(@as(?usize, @import("managed_checkpoint_assignment.zig").max_wire_bytes), catalogResponseLimit(input));
    const assignment_reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    assignment_reply.deinit(a);
    executor.assignment = false;
    input.managed_checkpoint_authority.assignment = null;
    executor.preview = true;
    input.managed_checkpoint_authority.preview = .{
        .incoming_store = 12,
        .sealed = .{ .cut = .{ .group = 401, .term = 2, .index = 3, .cohort = @splat(3), .donor = 7 }, .manifest_sha256 = @splat(4) },
    };
    try std.testing.expectEqual(@as(?usize, @import("managed_checkpoint_preview.zig").max_wire_bytes), catalogResponseLimit(input));
    const preview_reply = try client.readSystemCatalog("http://metadata.invalid", input, 25, null);
    preview_reply.deinit(a);
    executor.preview = false;
    input.managed_checkpoint_authority.preview = null;
    executor.discovery = true;
    input.managed_checkpoint_authority.include_activation_intent = true;
    executor.metadata_group = "22";
    try std.testing.expectError(error.MetadataGroupMismatch, client.readSystemCatalog("http://metadata.invalid", input, 25, null));
    executor.metadata_group = "21";
    executor.incarnation = "1123456789abcdef0123456789abcdef";
    try std.testing.expectError(error.MetadataIncarnationMismatch, client.readSystemCatalog("http://metadata.invalid", input, 25, null));
}

test "store report basis preserves the conflict only for the released unknown selector response" {
    const a = std.testing.allocator;
    const Executor = struct {
        status: u16 = 400,
        body: []const u8 = "invalid catalog request",
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return .{ .status = self.status, .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    _ = client.withSettingAuthority("report-basis-test-secret", "report-basis-test");
    const call: @import("../system_catalog/server_call.zig").Call = .{ .store_report_basis = 20 };
    const uri = "http://metadata.invalid";
    try std.testing.expectError(error.StoreReportBaseMismatch, client.readSystemCatalog(uri, call, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog(uri, .snapshot, 25, null));
    executor.status = 403;
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog(uri, call, 25, null));
    executor.status = 400;
    executor.body = "InvalidCatalogName";
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog(uri, call, 25, null));
    executor.status = 200;
    executor.body = "null";
    try std.testing.expectError(error.MetadataIncarnationUnavailable, client.readSystemCatalog(uri, call, 25, null));
}

test "metadata.lake index owner projection read negotiates older peers without weakening grants" {
    const a = std.testing.allocator;
    const authority = @import("../system_catalog/setting_authority.zig");
    const Executor = struct {
        status: u16 = 400,
        body: []const u8 = "invalid catalog request",
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (std.mem.indexOf(u8, request.body, "lake_source_owner_read") != null) {
                try authority.verify("owner-read-secret", "owner-read-issuer", .read, request.body, @intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s)), request.header(authority.header_name) orelse return error.TestUnexpectedResult);
            }
            return .{ .status = self.status, .headers = try alloc.alloc(http_common.Header, 0), .body = try alloc.dupe(u8, self.body) };
        }
    };
    var executor: Executor = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    client.setting_authority_secret = "owner-read-secret";
    client.setting_authority_issuer = "owner-read-issuer";
    const owner: @import("../system_catalog/server_call.zig").Call = .{ .lake_source_owner_read = 4 };
    const writer: @TypeOf(owner) = .{ .native_primary_writer_resume_cut = 31 };
    try std.testing.expectError(error.UnsupportedOperation, client.readSystemCatalog("http://metadata.invalid", owner, 25, null));
    try std.testing.expectError(error.UnsupportedOperation, client.readSystemCatalog("http://metadata.invalid", writer, 25, null));
    const lock_types = @import("../system_catalog/lock_authority.zig");
    const scope: lock_types.Query = .{
        .incarnation = @splat(1),
        .standalone = false,
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .database = 7,
        .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 },
    };
    var combined = scope;
    combined.retired_connection = .{ .id = @splat('a'), .node = 1 };
    try std.testing.expectError(error.UnsupportedOperation, client.readSystemCatalog("http://metadata.invalid", .{ .sql_lock_read = combined }, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", .{ .sql_lock_read = scope }, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", .snapshot, 25, null));
    executor.body = "InvalidCatalogName";
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", .{ .sql_lock_read = combined }, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", owner, 25, null));
    try std.testing.expectError(error.InvalidCatalogName, client.readSystemCatalog("http://metadata.invalid", writer, 25, null));
    executor.status = 403;
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog("http://metadata.invalid", .{ .sql_lock_read = combined }, 25, null));
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog("http://metadata.invalid", owner, 25, null));
    try std.testing.expectError(error.Forbidden, client.readSystemCatalog("http://metadata.invalid", writer, 25, null));
    executor.status = 409;
    executor.body = "RestoreJobFenced";
    try std.testing.expectError(error.RestoreJobFenced, client.readSystemCatalog("http://metadata.invalid", writer, 25, null));
    executor.body = "NativePrimaryRetired";
    try std.testing.expectError(error.NativePrimaryRetired, client.readSystemCatalog("http://metadata.invalid", writer, 25, null));

    executor.status = 503;
    executor.body = "NotLeader";
    try std.testing.expectError(error.NotLeader, client.readSystemCatalog("http://metadata.invalid", owner, 25, null));
}

test "metadata source scope HTTP client requires qualified correlated bounded replies" {
    const a = std.testing.allocator;
    const scopes = @import("../api/source_scope_metadata.zig");
    const Fake = struct {
        const Mode = enum { good, wrong_query, stale_cut, missing_ack, duplicate_ack, marker, wrong_type, lost };
        mode: Mode = .good,
        calls: usize = 0,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.mode == .lost) return error.Timeout;
            try std.testing.expect(request.header(internal_service_auth.header_name) != null);
            try std.testing.expect(request.header(routes.routing_remaining_ms_header) != null);
            try std.testing.expectEqual(@as(?usize, scopes.wire.max_reply_bytes), request.max_response_bytes);
            const input = try scopes.wire.decodeRequest(alloc, request.body);
            var reply: scopes.wire.Reply = .{ .version = 1, .request_digest = input.digest(), .snapshot = .{ .cut = .{ .group_id = input.query.metadata_group_id, .incarnation = input.query.metadata_incarnation, .index = input.query.minimum_applied_index }, .spec = .{ .actor_table_id = input.query.actor_table_id, .source_id = input.query.source_id, .generation = 1, .binding = @splat(3), .checkpoint_owner = .{ .metadata_group_id = input.query.metadata_group_id, .metadata_incarnation = input.query.metadata_incarnation, .namespace = @splat(4), .root_generation = 0, .group_id = 17 } }, .phase = .active, .actor_revision = 1, .live_definition = true, .checkpoint_table = "checkpoint" } };
            if (self.mode == .wrong_query) reply.request_digest[0] ^= 1;
            if (self.mode == .stale_cut) reply.snapshot.cut.index -= 1;
            var headers: std.ArrayList(http_common.Header) = .empty;
            errdefer {
                for (headers.items) |h| {
                    alloc.free(h.name);
                    alloc.free(h.value);
                }
                headers.deinit(alloc);
            }
            try headers.append(alloc, .{ .name = try alloc.dupe(u8, "Content-Type"), .value = try alloc.dupe(u8, if (self.mode == .wrong_type) "text/plain" else "application/json") });
            if (self.mode != .missing_ack) try headers.append(alloc, .{ .name = try alloc.dupe(u8, scopes.ack_header), .value = try alloc.dupe(u8, scopes.ack_value) });
            if (self.mode == .duplicate_ack) try headers.append(alloc, .{ .name = try alloc.dupe(u8, scopes.ack_header), .value = try alloc.dupe(u8, scopes.ack_value) });
            if (self.mode == .marker) try headers.append(alloc, .{ .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header), .value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed) });
            const body = try std.json.Stringify.valueAlloc(alloc, reply, .{});
            errdefer alloc.free(body);
            return .{ .status = 200, .headers = try headers.toOwnedSlice(alloc), .body = body };
        }
    };
    var fake: Fake = .{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &fake, .vtable = &.{ .execute = Fake.execute } });
    const input: scopes.wire.Request = .{ .version = 1, .query = .{ .metadata_group_id = 77, .metadata_incarnation = "11111111111111111111111111111111".*, .actor_table_id = 7, .source_id = @splat(2), .minimum_applied_index = 40 } };
    try std.testing.expectError(error.Unauthorized, client.captureSourceScope("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 0), fake.calls);
    _ = client.withInternalServiceAuth("source-scope-metadata-test-secret-long-enough", "source-scope-metadata-test");
    var result = try client.captureSourceScope("http://metadata.invalid", input, .{});
    defer result.deinit(a);
    try std.testing.expectEqualStrings("checkpoint", result.checkpoint_table);
    for ([_]Fake.Mode{ .wrong_query, .stale_cut, .missing_ack, .duplicate_ack, .marker, .wrong_type, .lost }) |mode| {
        fake.mode = mode;
        const before = fake.calls;
        try std.testing.expectError(if (mode == .lost) error.ReadUnavailable else error.SourceControlCorrupt, client.captureSourceScope("http://metadata.invalid", input, .{}));
        try std.testing.expectEqual(before + @as(usize, if (mode == .lost) 2 else 1), fake.calls);
    }
}

test "metadata pg publication transport validates confirmed writes without retrying a lost reply" {
    const a = std.testing.allocator;
    const publication = @import("pg_publication.zig");
    const Executor = struct {
        calls: usize = 0,
        lost: bool = false,
        body: []const u8,
        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expect(std.mem.endsWith(u8, request.uri, publication.path));
            if (self.lost) return error.Timeout;
            const headers = try alloc.alloc(http_common.Header, 1);
            headers[0] = .{
                .name = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_header),
                .value = try alloc.dupe(u8, routes.Routes.raft_mutation_outcome_committed),
            };
            return .{ .status = 200, .headers = headers, .body = try alloc.dupe(u8, self.body) };
        }
    };
    const next: publication.Record = .{ .database = @splat(2), .name = "docs_pub", .owner = @splat(3), .revision = 2, .members = null };
    const input: publication.Request = .{ .group = 1, .incarnation = @splat(1), .database = next.database, .name = next.name, .write = .{ .expected_revision = 1, .next = next } };
    var reply_body: publication.Reply = .{ .group = input.group, .incarnation = input.incarnation, .database = input.database, .name = input.name, .record = next };
    const body = try std.json.Stringify.valueAlloc(a, reply_body, .{});
    defer a.free(body);
    var executor: Executor = .{ .body = body };
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    var result = try client.accessPgPublication("http://metadata.invalid", input, .{});
    defer result.deinit();
    try std.testing.expectEqualDeep(next, result.value.record.?);
    executor.lost = true;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessPgPublication("http://metadata.invalid", input, .{}));
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor.lost = false;
    reply_body.record.?.revision = 3;
    const stale = try std.json.Stringify.valueAlloc(a, reply_body, .{});
    defer a.free(stale);
    executor.body = stale;
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.accessPgPublication("http://metadata.invalid", input, .{}));
}

test "index alias definition conflicts remain definite across metadata forwarding" {
    const Executor = struct {
        calls: usize = 0,
        body: []const u8 = "IndexReferencedByAlias",
        fn execute(ptr: *anyopaque, a: std.mem.Allocator, _: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{ .status = 409, .body = try a.dupe(u8, self.body) };
        }
    };
    var executor = Executor{};
    var client = MetadataHttpClient.init(std.testing.allocator, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    for ([_]anyerror{ error.EnrichmentInUse, error.IndexReferencedByAlias, error.IndexAliasGraphConflict }) |expected| {
        executor.body = @errorName(expected);
        const before = executor.calls;
        try std.testing.expectError(expected, client.replaceTableDefinition("http://metadata.invalid", "docs", "{}"));
        try std.testing.expectError(expected, client.replaceTableDefinitionStamped("http://metadata.invalid", "docs", "{}"));
        try std.testing.expectError(expected, client.dropIndex("http://metadata.invalid", "docs", "chunks"));
        try std.testing.expectError(expected, client.deleteArtifactEnrichment("http://metadata.invalid", "docs", "chunks"));
        try std.testing.expectEqual(before + 4, executor.calls);
    }
}

test "privacy transport retries a stale connection only with proof of non-delivery" {
    const Transport = struct {
        const helpers = @import("../api/http_route_helpers.zig");
        calls: usize = 0,
        failure: anyerror = error.EndOfStream,
        state: http_common.RequestDeliveryTracker.State,
        conflicting_headers: bool = false,

        fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(.POST, request.method);
            try std.testing.expectEqualStrings("scan", request.body);
            if (self.calls > 1) return helpers.textResponse(a, 202, "accepted");
            if (self.conflicting_headers) return helpers.textResponseWithHeaders(a, 503, "unavailable", &.{
                .{ .name = http_common.metadata_mutation_not_admitted_header, .value = http_common.metadata_mutation_not_admitted_value },
                .{ .name = routes.Routes.raft_mutation_outcome_header, .value = routes.Routes.raft_mutation_outcome_unknown },
            });
            const delivery = request.delivery_tracker orelse return error.MissingDeliveryTracker;
            switch (self.state) {
                .not_sent => delivery.markNotSent(),
                .may_have_been_sent => delivery.markMayHaveBeenSent(),
                .unknown => {},
            }
            return self.failure;
        }
    };
    const a = std.testing.allocator;
    var transport: Transport = .{ .state = .unknown };
    var client = MetadataHttpClient.init(a, .{ .ptr = &transport, .vtable = &.{ .execute = Transport.execute } });
    for ([_]anyerror{ error.HttpConnectionClosing, error.EndOfStream, error.Timeout, error.ConnectionTimedOut, error.ConnectionRefused, error.ConnectionResetByPeer, error.BrokenPipe }) |failure| {
        for ([_]http_common.RequestDeliveryTracker.State{ .not_sent, .may_have_been_sent, .unknown }) |state| {
            transport = .{ .failure = failure, .state = state };
            if (state == .not_sent or (state == .unknown and failure == error.ConnectionRefused)) {
                var accepted = try client.forwardPrivacyMutation("http://metadata.invalid", "docs", "scan", null, true, .{});
                defer accepted.deinit(a);
                try std.testing.expectEqual(@as(u16, 202), accepted.response.status);
                try std.testing.expectEqual(@as(usize, 2), transport.calls);
            } else {
                try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.forwardPrivacyMutation("http://metadata.invalid", "docs", "scan", null, true, .{}));
                try std.testing.expectEqual(@as(usize, 1), transport.calls);
            }
        }
    }
    transport = .{ .state = .unknown, .conflicting_headers = true };
    var conflict = try client.forwardPrivacyMutation("http://metadata.invalid", "docs", "scan", null, true, .{});
    defer conflict.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), transport.calls);
    try std.testing.expectEqual(.unknown, conflict.response.metadata_mutation_outcome.?);
}

test "index alias and table definition replacements retry only proved non-application" {
    const Reply = struct {
        const Helpers = @import("../api/http_route_helpers.zig");
        const Mode = enum { replay, always_loses, no_proof, conflicting_proof, wrong_status, reply_error, local_error };
        mode: Mode = .replay,
        calls: usize = 0,

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(.PUT, request.method);
            try std.testing.expectEqualStrings("pinned-definition", request.body);
            const name = routes.Routes.raft_mutation_outcome_header;
            const not_applied = routes.Routes.raft_mutation_outcome_not_applied;
            if (self.mode == .replay and self.calls == 2) return Helpers.textResponse(alloc, 202,
                \\{"metadata_group_id":1,"metadata_incarnation":"11111111111111111111111111111111","term":1,"index":42}
            );
            return switch (self.mode) {
                .replay, .always_loses => Helpers.textResponseWithHeaders(alloc, 503, "", &.{
                    .{ .name = name, .value = not_applied },
                    .{ .name = "Retry-After", .value = "0" },
                }),
                .no_proof => Helpers.textResponse(alloc, 503, ""),
                .reply_error => error.InvalidResponse,
                .local_error => {
                    request.delivery_tracker.?.markNotSent();
                    return error.OutOfMemory;
                },
                .conflicting_proof => Helpers.textResponseWithHeaders(alloc, 503, "", &.{
                    .{ .name = name, .value = not_applied },
                    .{ .name = name, .value = routes.Routes.raft_mutation_outcome_unknown },
                }),
                .wrong_status => Helpers.textResponseWithHeaders(alloc, 500, "", &.{.{ .name = name, .value = not_applied }}),
            };
        }
    };
    const alloc = std.testing.allocator;
    var executor: Reply = .{};
    var client = MetadataHttpClient.init(alloc, .{ .ptr = &executor, .vtable = &.{ .execute = Reply.execute } });
    const uri = "http://metadata.invalid";

    const stamp = (try client.tryReplaceTableDefinitionStamped(uri, "docs", "pinned-definition")).?;
    try std.testing.expectEqual(@as(u64, 42), stamp.index);
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor.calls = 0;
    try client.replaceTableDefinition(uri, "docs", "pinned-definition");
    try std.testing.expectEqual(@as(usize, 2), executor.calls);
    executor = .{ .mode = .always_loses };
    try std.testing.expectError(error.MetadataMutationNotApplied, client.tryReplaceTableDefinitionStamped(uri, "docs", "pinned-definition"));
    try std.testing.expectEqual(max_metadata_not_leader_retries + 1, executor.calls);
    executor = .{ .mode = .local_error };
    try std.testing.expectError(error.OutOfMemory, client.tryReplaceTableDefinitionStamped(uri, "docs", "pinned-definition"));
    try std.testing.expectEqual(@as(usize, 1), executor.calls);
    for ([_]Reply.Mode{ .no_proof, .conflicting_proof, .wrong_status, .reply_error }) |mode| {
        executor = .{ .mode = mode };
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.tryReplaceTableDefinitionStamped(uri, "docs", "pinned-definition"));
        try std.testing.expectEqual(@as(usize, 1), executor.calls);
    }
}

test "catalog index drop reads one exact position or falls back without redelivery" {
    const a = std.testing.allocator;
    const stamp: metadata_api.CatalogMutationStamp = .{ .metadata_group_id = 9, .metadata_incarnation = @splat(8), .term = 42, .index = 63 };
    const wire = try std.json.Stringify.valueAlloc(a, stamp, .{});
    defer a.free(wire);
    const Executor = struct {
        calls: usize = 0,
        value: ?[]const u8 = null,

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, req: http_common.HttpRequest) !http_common.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(.DELETE, req.method);
            try std.testing.expect(std.mem.endsWith(u8, req.uri, "/tables/books/indexes/body"));
            self.calls += 1;
            var result: http_common.HttpResponse = .{ .status = 204, .body = try alloc.dupe(u8, "") };
            errdefer result.deinit(alloc);
            if (self.value) |value| {
                const headers = try alloc.alloc(http_common.Header, 1);
                errdefer alloc.free(headers);
                const name = try alloc.dupe(u8, routes.Routes.catalog_mutation_stamp_header);
                errdefer alloc.free(name);
                headers[0] = .{ .name = name, .value = try alloc.dupe(u8, value) };
                result.headers = headers;
            }
            return result;
        }
    };
    var executor = Executor{};
    var client = MetadataHttpClient.init(a, .{ .ptr = &executor, .vtable = &.{ .execute = Executor.execute } });
    const base = "http://metadata";
    try std.testing.expectEqual(null, try client.dropIndexStampedWithBudget(base, "books", "body", null));
    executor.value = wire;
    try std.testing.expectEqualDeep(stamp, (try client.dropIndexStampedWithBudget(base, "books", "body", null)).?);
    executor.value = "{}";
    try std.testing.expectError(error.MetadataMutationOutcomeUnknown, client.dropIndexStampedWithBudget(base, "books", "body", null));
    try std.testing.expectEqual(3, executor.calls);
}
