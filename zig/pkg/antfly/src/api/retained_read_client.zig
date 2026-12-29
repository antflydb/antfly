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
const rpc = @import("retained_read_rpc.zig");
const registry = @import("../storage/retained_read_registry.zig");
const reads = @import("antfly_local_sources").api_table_read_source;
const types = @import("antfly_local_sources").storage_db_types;
const metadata = @import("../metadata/api.zig");
const http = @import("antfly_local_sources").common_http_http_common;
const time = @import("antfly_platform").time;

fn unpublishedAdmissionBusy(operation: @FieldType(rpc.Request, "operation"), status: u16, acknowledged: bool, body: []const u8) bool {
    if (status != 503 or !acknowledged) return false;
    // This RPC is a readiness barrier. It cannot allocate a snapshot or
    // advance a cursor. Let the statement release every route and retry
    // the whole admission under its original deadline after an election.
    if (operation == .admit and std.mem.eql(u8, body, "NotLeader")) return true;
    if (!std.mem.eql(u8, body, "ReadUnavailable")) return false;
    return switch (operation) {
        .admit, .admit_graph, .capture, .validate, .snapshot, .open => true,
        // These operations can run after query evaluation/row delivery. A
        // negative reply never authorizes replay of an advanced cursor.
        .open_snapshot, .open_frozen, .next, .normalize, .range_proofs, .close, .cancel, .renew_snapshot, .graph_page, .graph_snapshot, .graph_invoke, .graph_open => false,
    };
}

/// Owns endpoint and catalog capability bytes. Executor must be a stable
/// server-owned authenticated transport, never a stack-built hosted adapter.
pub const Client = struct {
    alloc: std.mem.Allocator,
    executor: http.RequestExecutor,
    uri: []u8,
    route: []u8,
    schema_version: u32,
    // SQL scan and snapshot deadlines are absolute platform monotonic timestamps.
    deadline_ns: u64,
    token: registry.Token,
    connection: u128,
    sequence: u64 = 0,
    poisoned: std.atomic.Value(bool) = .init(false),
    pages: reads.RelationalReadView.Controlled = undefined,
    native_descriptor: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    owner_minter: ?@import("antfly_local_sources").common_relation_owner_authority.Minter = null,
    table_id: u64 = 0,
    group_id: u64 = 0,

    fn create(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !*Client {
        // Table names are escaped at the path boundary, not interpolated raw.
        const escaped = try @import("http_client.zig").percentEncodePathComponent(alloc, table);
        defer alloc.free(escaped);
        const self = try alloc.create(Client);
        errdefer alloc.destroy(self);
        const uri = try std.fmt.allocPrint(alloc, "{s}/internal/v1/groups/{d}/tables/{s}/retained-read", .{ std.mem.trimEnd(u8, base_uri, "/"), route.route.group_id, escaped });
        errdefer alloc.free(uri);
        const encoded_route = try std.json.Stringify.valueAlloc(alloc, route, .{});
        errdefer alloc.free(encoded_route);
        const connection = try newConnection(executor);
        self.* = .{ .alloc = alloc, .executor = executor, .uri = uri, .route = encoded_route, .schema_version = schema_version, .deadline_ns = deadline_ns orelse time.monotonicNs() +| 30 * std.time.ns_per_s, .token = undefined, .connection = connection, .native_descriptor = if (route.route.execution == .native_local) route.route.execution.native_local else null, .owner_minter = route.admission_relation_minter, .table_id = route.table_id, .group_id = route.route.group_id };
        return self;
    }

    fn newConnection(executor: http.RequestExecutor) !u128 {
        const clock = executor.clock_io orelse return error.ReadUnavailable;
        var receiver = try clock.receive();
        var nonce: [16]u8 = undefined;
        try receiver.io().randomSecure(&nonce);
        const connection = std.mem.readInt(u128, &nonce, .little);
        if (connection == 0) return error.ReadUnavailable;
        return connection;
    }

    fn destroy(self: *Client) void {
        const alloc = self.alloc;
        alloc.free(self.uri);
        alloc.free(self.route);
        alloc.destroy(self);
    }

    pub fn admit(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !void {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        defer self.destroy();
        var response = try self.call(.{ .operation = .admit, .schema_version = schema_version });
        defer response.deinit(alloc);
    }

    pub fn openFrozen(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, binding: reads.FrozenBinding, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        if (opts.required_sql_indexes.len != 0 or opts.sql_document_preimage or opts.include_range_proofs) return error.InvalidRetainedReadQuery;
        const self = try create(alloc, executor, base_uri, table, route, schema_version, opts.execution_deadline_ns);
        errdefer self.destroy();
        const query = opts.relational_query orelse return error.InvalidRetainedReadQuery;
        errdefer self.cancelUnknown();
        var response = try self.callWithCancellation(.{
            .operation = .open_frozen,
            .frozen = binding,
            .schema_version = schema_version,
            .connection = self.connection,
            .lease_ms = rpc.max_lease_ms,
            .from = from,
            .to = to,
            .query = query,
            .filter_query_json = opts.filter_query_json,
            .inclusive_from = opts.inclusive_from,
            .exclusive_to = opts.exclusive_to,
            .include_content_hashes = opts.include_content_hashes,
            .include_range_proofs = opts.include_range_proofs,
            .privacy_policy_version = opts.privacy_policy_version,
            .row_policy_principal_proof = opts.row_policy_principal_proof,
            .row_policy_database = opts.row_policy_database,
        }, opts.cancellation);
        defer response.deinit(alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        self.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        return self.pages.bind(self, &.{ .next = next, .close = close }, null, null);
    }

    pub fn admitGraph(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !void {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        defer self.destroy();
        var response = try self.call(.{ .operation = .admit_graph, .schema_version = schema_version, .lease_ms = rpc.max_lease_ms });
        defer response.deinit(alloc);
    }

    pub fn capture(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !?reads.StatementReadFence {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        errdefer self.destroy();
        errdefer self.cancelUnknown();
        var response = try self.call(.{ .operation = .capture, .schema_version = schema_version, .lease_ms = 5000, .connection = self.connection });
        defer response.deinit(alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        if (parsed.value.busy and parsed.value.token == null) {
            self.destroy();
            return null;
        }
        self.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        return .{ .graph_finalizes_validation = true, .ptr = self, .vtable = &.{ .validate = validate, .open = open, .capture_snapshot = captureSnapshot, .capture_snapshot_with_graphs = captureSnapshotWithGraphs, .capture_graph = captureGraph, .release = close } };
    }
    fn call(self: *Client, request: rpc.Request) !http.HttpResponse {
        return self.callUntil(self.alloc, request, null, self.deadline_ns);
    }
    fn callWithCancellation(self: *Client, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken) !http.HttpResponse {
        return self.callUntil(self.alloc, request, token, self.deadline_ns);
    }
    fn callAlloc(self: *Client, a: std.mem.Allocator, request: rpc.Request) !http.HttpResponse {
        return self.callUntil(a, request, null, self.deadline_ns);
    }
    // Imported snapshots can serve multiple transactions while the session
    // worker renews the same token. Each RPC owns its deadline.
    fn callUntil(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken, deadline_ns: u64) !http.HttpResponse {
        var cancellation: ?http.RequestCancellation = if (token) |value| http.RequestCancellation.fromToken(value) else null;
        const cleanup = request.operation == .close or request.operation == .cancel;
        if (self.poisoned.load(.acquire) and !cleanup) return error.RetainedReadRestartRequired;
        const now = time.monotonicNs();
        if (now >= deadline_ns and !cleanup) return error.DeadlineExceeded;
        const timeout: u32 = if (cleanup) 100 else @intCast(@max(1, @min(5000, (deadline_ns -| now) / std.time.ns_per_ms)));
        const body = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(body);
        if (body.len > rpc.max_request_bytes) return error.InvalidRetainedReadQuery;
        var timeout_buffer: [16]u8 = undefined;
        var header_storage: [5]http.RequestHeader = undefined;
        header_storage[0..3].* = .{
            .{ .name = "accept", .value = @import("retained_read_page.zig").media_type },
            .{ .name = metadata.catalog_route_fence_header, .value = self.route },
            .{ .name = metadata.catalog_route_deadline_ms_header, .value = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout}) },
        };
        var header_count: usize = 3;
        const authority = @import("antfly_local_sources").common_relation_owner_authority;
        const owned_grant = if (self.native_descriptor) |descriptor| grant: {
            if (descriptor.kind != .temporary) break :grant null;
            const minter = self.owner_minter orelse return error.SqlTemporaryRelationNotOwned;
            try descriptor.requireConnectionOwner(minter.owner);
            break :grant try minter.mint(self.alloc, .{ .purpose = .read, .table_id = self.table_id, .group_id = self.group_id, .descriptor_fingerprint = try descriptor.fingerprint(), .body_digest = authority.bodyDigest(body) });
        } else null;
        defer if (owned_grant) |value| self.alloc.free(value);
        var digest_buffer: [64]u8 = undefined;
        if (owned_grant) |value| {
            header_storage[header_count] = .{ .name = authority.header, .value = value };
            header_count += 1;
            if (self.owner_minter.?.command_fence_digest) |digest| {
                digest_buffer = std.fmt.bytesToHex(digest, .lower);
                header_storage[header_count] = .{ .name = authority.command_digest_header, .value = &digest_buffer };
                header_count += 1;
            }
        }
        // NEVER retry: capture/open may have allocated a capability; next may
        // already have advanced. Unknown handles are bounded by owner expiry.
        var response = self.executor.execute(a, .{ .method = .POST, .uri = self.uri, .headers = header_storage[0..header_count], .content_type = "application/json", .body = body, .timeout_ms = timeout, .cancellation = if (cancellation) |*value| value else null, .max_response_bytes = rpc.max_response_bytes }) catch |err| {
            self.poisoned.store(true, .release);
            return err;
        };
        errdefer response.deinit(a);
        // This negative capability response is safe to classify without a
        // success acknowledgement. It authorizes no cursor/page reuse: the
        // caller must release captures and explicitly activate via Raft.
        if (response.status == 409 and std.mem.eql(u8, response.body, "SqlRangeTrackingRequired")) {
            self.poisoned.store(true, .release);
            return error.SqlRangeTrackingRequired;
        }
        // Normalization and retained graph reads do not advance a row cursor
        // or commit. An authenticated, protocol-acknowledged, canonical negative
        // result must preserve validation/cancellation/resource identity.
        // Unknown names cannot select a typed failure. Never replay this RPC.
        if ((request.operation == .normalize or request.operation == .graph_page) and response.status >= 400 and response.status < 600 and
            std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value))
        {
            if (@import("antfly_runtime_abi").error_abi.errorFromStableName(response.body)) |err| {
                if (rpc.normalizationFailureHttpStatus(err) == response.status) {
                    self.poisoned.store(true, .release);
                    return err;
                }
            }
        }
        const graph_operation = request.operation == .graph_invoke or request.operation == .graph_snapshot or request.operation == .graph_open or request.operation == .admit_graph;
        // The owner may reject a service credential before route admission.
        // Keep canonical graph policy failures, but never interpret a denial
        // as a cursor restart, a vector fallback or a retryable graph error.
        if (response.status == 401 or response.status == 403) {
            self.poisoned.store(true, .release);
            if (graph_operation) {
                if (rpc.graph_errors.get(response.body)) |err| {
                    if (rpc.errorStatus(err) == response.status) return err;
                }
            }
            return error.Forbidden;
        }
        // Preserve the local owner's narrow vector fallback contract. Only
        // an acknowledged rejection before cursor creation qualifies.
        if (request.operation == .open and request.query != null and request.query.?.tenant_vector != null and
            response.status != 200 and std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value))
        {
            for ([_]anyerror{ error.IndexNotFound, error.IndexRebuilding, error.DenseSnapshotNeedsPrimary, error.UnsupportedSqlExecution, error.SqlStatementReadUnavailable, error.IncompletePublishedSnapshot }) |err| {
                if (rpc.errorStatus(err) == response.status and std.mem.eql(u8, @errorName(err), response.body)) {
                    self.poisoned.store(true, .release);
                    return err;
                }
            }
        }
        if (request.operation == .next and response.status == 409 and std.mem.eql(u8, response.body, "VersionConflict")) {
            self.poisoned.store(true, .release);
            return error.VersionConflict;
        }
        // These canonical failures never authorize cursor reuse. Preserve the
        // Cypher owner error identity while poisoning this handle, without
        // requiring a success acknowledgement on a rejected operation.
        if (graph_operation) {
            if (response.status == 503 and std.mem.eql(u8, response.body, "NotLeader")) {
                self.poisoned.store(true, .release);
                return error.NotLeader;
            }
            if (response.status == 503 and std.mem.eql(u8, response.body, "ReadUnavailable")) {
                self.poisoned.store(true, .release);
                return error.ReadUnavailable;
            }
            if (response.status != 200) if (rpc.graph_errors.get(response.body)) |err| {
                self.poisoned.store(true, .release);
                return err;
            };
        }
        if (response.status != 200 or !std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value)) {
            const reason = if (response.status != 200 and response.body.len <= 96) known_error: {
                for (response.body) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '_') break :known_error "unclassified";
                break :known_error response.body;
            } else "unclassified";
            std.log.warn("retained read rejected operation={s} status={} catalog_ack={} reason={s}", .{ @tagName(request.operation), response.status, std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value), reason });
            self.poisoned.store(true, .release);
            if (unpublishedAdmissionBusy(request.operation, response.status, std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value), response.body)) return error.ReadUnavailable;
            return error.RetainedReadRestartRequired;
        }
        if (request.privacy_policy_version) |version| if (!std.mem.allEqual(u8, &version, 0)) {
            if (!std.mem.eql(u8, response.header("X-Antfly-Privacy-Fence") orelse "", &version)) {
                self.poisoned.store(true, .release);
                return error.RetainedReadRestartRequired;
            }
        };
        return response;
    }

    pub fn validate(ptr: *anyopaque) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .validate, .schema_version = self.schema_version, .token = self.token });
        defer response.deinit(self.alloc);
    }

    /// Explicit heartbeat for a transaction-owned snapshot. This never opens
    /// a replacement cut. As with other retained operations, ambiguous delivery
    /// poisons the client; recovery must not silently recapture newer data.
    pub fn renewSnapshot(self: *Client, lease_ms: u32) !void {
        return self.renewSnapshotUntil(lease_ms, self.deadline_ns);
    }

    fn renewSnapshotUntil(self: *Client, lease_ms: u32, deadline_ns: u64) !void {
        if (lease_ms == 0 or lease_ms > rpc.max_lease_ms) return error.InvalidRetainedReadLease;
        var response = try self.callUntil(self.alloc, .{ .operation = .renew_snapshot, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = lease_ms }, null, deadline_ns);
        defer response.deinit(self.alloc);
        // Resource retention is not execution admission. Heartbeats must never
        // extend the caller's statement deadline or bypass its cancellation.
    }

    fn captureSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
        return captureSnapshotWithGraphs(ptr, alloc, &.{});
    }
    fn captureSnapshotWithGraphs(ptr: *anyopaque, alloc: std.mem.Allocator, indexes: []const []const u8) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .snapshot, .graph_indexes = indexes, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = rpc.max_lease_ms });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        const token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        errdefer {
            var cleanup: ?http.HttpResponse = self.call(.{ .operation = .close, .schema_version = self.schema_version, .token = token }) catch null;
            if (cleanup) |*value| value.deinit(self.alloc);
        }
        const snapshot = try alloc.create(Client);
        errdefer alloc.destroy(snapshot);
        const uri = try alloc.dupe(u8, self.uri);
        errdefer alloc.free(uri);
        const route = try alloc.dupe(u8, self.route);
        errdefer alloc.free(route);
        snapshot.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = self.deadline_ns, .token = token, .connection = self.connection, .native_descriptor = self.native_descriptor, .owner_minter = self.owner_minter, .table_id = self.table_id, .group_id = self.group_id };
        return .{ .ptr = snapshot, .vtable = &.{ .renew = renewRetainedSnapshot, .open = openSnapshot, .graph_page = graphPage, .release = close } };
    }

    fn captureGraph(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("antfly_local_sources").storage_statement_read_fence.GraphInput) !@import("antfly_local_sources").storage_statement_read_fence.GraphRead {
        const self: *Client = @ptrCast(@alignCast(ptr));
        errdefer self.cancelUnknown();
        var response = try self.call(.{ .operation = .graph_snapshot, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = rpc.max_lease_ms, .graph = input });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        const token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        const snapshot = try alloc.create(Client);
        errdefer alloc.destroy(snapshot);
        const uri = try alloc.dupe(u8, self.uri);
        errdefer alloc.free(uri);
        const route = try alloc.dupe(u8, self.route);
        errdefer alloc.free(route);
        snapshot.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = self.deadline_ns, .token = token, .connection = self.connection };
        return .{ .ptr = snapshot, .vtable = &.{ .invoke = invokeGraph, .release = close, .open_sql = openGraphSql } };
    }
    fn invokeGraph(ptr: *anyopaque, alloc: std.mem.Allocator, body: []const u8) ![]u8 {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.callAlloc(alloc, .{ .operation = .graph_invoke, .schema_version = self.schema_version, .token = self.token, .graph_body = body });
        defer response.deinit(alloc);
        const owner = response.owner_allocator orelse alloc;
        if (owner.ptr == alloc.ptr and owner.vtable == alloc.vtable) {
            const bytes = response.body;
            response.body = &.{};
            return bytes;
        }
        return alloc.dupe(u8, response.body);
    }

    fn openGraphSql(ptr: *anyopaque, alloc: std.mem.Allocator, table: []const u8, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.openKind(alloc, from, to, opts, .graph_open, table);
    }
    fn open(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.openKind(alloc, from, to, opts, .open, "");
    }

    fn renewRetainedSnapshot(ptr: *anyopaque, deadline_ns: ?u64) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        try self.renewSnapshotUntil(rpc.max_lease_ms, deadline_ns orelse time.monotonicNs() +| 5 * std.time.ns_per_s);
    }

    fn graphPage(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Request) !@import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Page {
        const self: *Client = @ptrCast(@alignCast(ptr));
        try request.check();
        const deadline_ns = request.execution_deadline_ns orelse time.monotonicNs() +| 5 * std.time.ns_per_s;
        var response = try self.callUntil(self.alloc, .{ .operation = .graph_page, .schema_version = self.schema_version, .token = self.token, .graph_page_request = .{
            .index = request.index,
            .key = request.key,
            .edge_types = request.edge_types,
            .direction = request.direction,
            .cursor = request.cursor,
            .limits = request.limits,
        } }, request.cancellation, deadline_ns);
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        try request.check();
        return (parsed.value.graph_page orelse return error.InvalidRetainedReadResponse).clone(alloc);
    }

    fn openSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        const self: *Client = @ptrCast(@alignCast(ptr));
        if (opts.cancellation) |token| try token.check();
        return self.openKind(alloc, from, to, opts, .open_snapshot, "");
    }

    fn openKind(self: *Client, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions, kind: @FieldType(rpc.Request, "operation"), table: []const u8) !reads.RelationalReadView {
        if (kind != .open and opts.required_sql_indexes.len != 0) return error.UnsupportedSqlExecution;
        var parsed_query: ?std.json.Parsed(types.RelationalRowQuery) = null;
        defer if (parsed_query) |*parsed| parsed.deinit();
        const query = opts.relational_query orelse blk: {
            parsed_query = try std.json.parseFromSlice(types.RelationalRowQuery, alloc, opts.relational_query_json, .{ .parse_numbers = false });
            break :blk parsed_query.?.value;
        };
        // Preallocate the local owner before creating the remote capability.
        const cursor = try alloc.create(Client);
        errdefer alloc.destroy(cursor);
        const uri = try alloc.dupe(u8, self.uri);
        errdefer alloc.free(uri);
        const route = try alloc.dupe(u8, self.route);
        errdefer alloc.free(route);
        // An unknown cursor must be cancellable without disconnecting the
        // shared snapshot, its importer, or other active scans.
        const connection = if (kind == .open_snapshot) try newConnection(self.executor) else self.connection;
        errdefer self.cancelConnection(connection);
        const deadline_ns = if (kind == .open_snapshot)
            opts.execution_deadline_ns orelse time.monotonicNs() +| 30 * std.time.ns_per_s
        else
            self.deadline_ns;
        var response = try self.callUntil(self.alloc, .{ .operation = kind, .graph_table = table, .schema_version = self.schema_version, .token = self.token, .connection = connection, .lease_ms = rpc.max_lease_ms, .from = from, .to = to, .query = query, .required_sql_indexes = opts.required_sql_indexes, .filter_query_json = opts.filter_query_json, .inclusive_from = opts.inclusive_from, .exclusive_to = opts.exclusive_to, .sql_document_preimage = opts.sql_document_preimage, .include_content_hashes = opts.include_content_hashes, .include_range_proofs = opts.include_range_proofs, .row_policy_principal_proof = opts.row_policy_principal_proof, .row_policy_database = opts.row_policy_database, .privacy_policy_version = opts.privacy_policy_version }, opts.cancellation, deadline_ns);
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        if (query.text_filter) |text| {
            var expected: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(text.query, &expected, .{});
            if (parsed.value.text_filter_digest == null or !std.mem.eql(u8, &expected, &parsed.value.text_filter_digest.?)) return error.UnsupportedSqlExecution;
        } else if (query.tenant_vector) |vector| {
            if (!std.meta.eql(parsed.value.text_filter_digest, @as(?[32]u8, vector.digest()))) return error.UnsupportedSqlExecution;
        } else if (parsed.value.text_filter_digest != null) return error.InvalidRetainedReadResponse;
        try types.sql_view_index_requirements.requireDigest(opts.required_sql_indexes, parsed.value.required_indexes_digest);
        cursor.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = deadline_ns, .token = parsed.value.token orelse return error.InvalidRetainedReadResponse, .connection = connection, .native_descriptor = self.native_descriptor, .owner_minter = self.owner_minter, .table_id = self.table_id, .group_id = self.group_id };
        return cursor.pages.bind(cursor, &.{ .next = next, .close = close, .normalize = normalize, .range_proofs = rangeProofs }, parsed.value.text_filter_digest, parsed.value.required_indexes_digest);
    }

    fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32, request: *const reads.RelationalReadView.RequestContext) !reads.RelationalReadView.Page {
        const self: *Client = @ptrCast(@alignCast(ptr));
        // A later Execute can narrow, never renew, this cursor's budget.
        // Borrow only during this RPC. Cleanup owns its separate deadline.
        var current = try request.platformDeadline();
        const deadline = @min(self.deadline_ns, current.deadline_ns orelse self.deadline_ns);
        current.deadline_ns = deadline;
        try current.ensureDeadlineActive();
        errdefer self.poisoned.store(true, .release);
        var response = try self.callUntil(self.alloc, .{ .operation = .next, .schema_version = self.schema_version, .token = self.token, .sequence = self.sequence, .limit = limit }, current.deadlineCancellation(), deadline);
        defer response.deinit(self.alloc);
        try current.ensureActive();
        var page = try rpc.decodePage(alloc, response.body, self.sequence, self.schema_version, limit);
        errdefer page.deinit();
        try current.ensureActive();
        self.sequence += 1;
        return page;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        if (self.call(.{ .operation = .close, .schema_version = self.schema_version, .token = self.token })) |value| {
            var response = value;
            response.deinit(self.alloc);
        } else |_| {}
        self.destroy();
    }

    fn rangeProofs(ptr: *anyopaque, alloc: std.mem.Allocator) ![]@import("antfly_local_sources").storage_range_protection.Proof {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .range_proofs, .schema_version = self.schema_version, .token = self.token });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        const proofs = parsed.value.range_proofs;
        if (proofs.len == 0 or proofs.len > @import("antfly_local_sources").api_range_read_guards.max_proofs) return error.InvalidRetainedReadResponse;
        for (proofs, 0..) |proof, i| {
            const tracking = @import("antfly_local_sources").storage_range_protection;
            tracking.validateProof(proof) catch return error.InvalidRetainedReadResponse;
            if (i != 0 and !tracking.proofLess(proofs[i - 1], proof)) return error.InvalidRetainedReadResponse;
        }
        return alloc.dupe(@import("antfly_local_sources").storage_range_protection.Proof, proofs);
    }

    fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .normalize, .schema_version = self.schema_version, .token = self.token, .writes = writes });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        if (parsed.value.writes.len != writes.len) return error.InvalidRetainedReadResponse;
        const result = try alloc.alloc(types.BatchWrite, writes.len);
        var initialized: usize = 0;
        errdefer {
            for (result[0..initialized]) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
                for (row.json_null_fields) |field| alloc.free(field);
                if (row.json_null_fields.len != 0) alloc.free(row.json_null_fields);
            }
            alloc.free(result);
        }
        for (writes, parsed.value.writes, result) |input, row, *out| {
            if (!std.mem.eql(u8, input.key, row.key)) return error.InvalidRetainedReadResponse;
            const key = try alloc.dupe(u8, row.key);
            errdefer alloc.free(key);
            const value = try alloc.dupe(u8, row.value);
            errdefer alloc.free(value);
            out.* = .{ .key = key, .value = value, .json_null_fields = try types.cloneJsonNullFields(alloc, row.json_null_fields) };
            initialized += 1;
        }
        return result;
    }

    fn cancelUnknown(self: *Client) void {
        self.cancelConnection(self.connection);
    }

    fn cancelConnection(self: *Client, connection: u128) void {
        if (self.call(.{ .operation = .cancel, .schema_version = self.schema_version, .connection = connection })) |value| {
            var response = value;
            response.deinit(self.alloc);
        } else |_| {}
    }
};

pub const consumer_tests = consumerTests();
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const root = @import("antfly_source_root");
    if (@hasDecl(root, "implementation_tests_only") and root.implementation_tests_only) return struct {};
    return struct {
        test "retained read client admission retries require an exact unpublished owner rejection" {
            const Operation = @FieldType(rpc.Request, "operation");
            for (std.meta.tags(Operation)) |operation| {
                const expected = switch (operation) {
                    .admit, .admit_graph, .capture, .validate, .snapshot, .open => true,
                    else => false,
                };
                try std.testing.expectEqual(operation == .admit, unpublishedAdmissionBusy(operation, 503, true, "NotLeader"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 503, false, "NotLeader"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 409, true, "NotLeader"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 503, true, "NotLeader\n"));
                try std.testing.expectEqual(expected, unpublishedAdmissionBusy(operation, 503, true, "ReadUnavailable"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 503, false, "ReadUnavailable"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 409, true, "ReadUnavailable"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 503, true, "RetainedReadExpired"));
                try std.testing.expect(!unpublishedAdmissionBusy(operation, 503, true, "ReadUnavailable\n"));
            }
        }

        test "retained read client renews the exact snapshot and fails closed on lost acknowledgement" {
            const Fixture = struct {
                registry_owner: *registry.Registry,
                calls: usize = 0,
                closed: usize = 0,
                lose_renewal: bool = false,
                const scope = registry.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
                const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.closed += 1;
                }
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    var input = try std.json.parseFromSlice(rpc.Request, alloc, request.body, .{});
                    defer input.deinit();
                    const body = try rpc.execute(alloc, .{ .registry = self.registry_owner, .source = .{ .ptr = self, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined } } }, scope, "rows", input.value);
                    errdefer alloc.free(body);
                    if (self.lose_renewal and input.value.operation == .renew_snapshot) return error.ConnectionResetByPeer;
                    const headers = try alloc.alloc(http.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer alloc.free(name);
                    headers[0] = .{ .name = name, .value = try alloc.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = 200, .body = body, .headers = headers };
                }
            };
            const a = std.testing.allocator;
            var lifetime = try registry.Registry.init(a, std.testing.io, 1, 8, 8, 30 * std.time.ns_per_s);
            defer lifetime.deinit();
            var fixture: Fixture = .{ .registry_owner = &lifetime };
            // A live native deadline must survive an unrelated HTTP clock epoch.
            var vtable = std.testing.io.vtable.*;
            vtable.now = struct {
                fn now(_: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
                    return .{ .nanoseconds = std.math.maxInt(u64) };
                }
            }.now;
            const transport_io: std.Io = .{ .userdata = std.testing.io.userdata, .vtable = &vtable };
            const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&transport_io), .vtable = &.{ .execute = Fixture.execute } };
            const client = try Client.create(a, executor, "http://peer", "rows", Fixture.route, 5, null);
            var client_closed = false;
            defer if (!client_closed) Client.close(client);
            const now = time.monotonicNs();
            client.deadline_ns = now + 10 * std.time.ns_per_s;
            const request_deadline = client.deadline_ns;
            client.token = try lifetime.insert(Fixture.scope, client.connection, now, now + std.time.ns_per_s, .{ .ptr = &fixture, .close = Fixture.release, .kind = .snapshot });
            const original = client.token;
            const owner: @import("retained_read_owner.zig").Owner = .{ .registry = &lifetime, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined } } };
            try std.testing.expectError(error.InvalidRetainedReadToken, rpc.execute(a, owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5 }));
            try std.testing.expectError(error.RetainedReadScopeChanged, rpc.execute(a, owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5, .token = original, .connection = 0 }));
            // Failure to allocate the acknowledgement cannot mutate retention.
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            try std.testing.expectError(error.OutOfMemory, rpc.execute(failing.allocator(), owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5, .token = original, .connection = client.connection, .lease_ms = rpc.max_lease_ms }));
            try std.testing.expectError(error.RetainedReadExpired, lifetime.borrow(original, Fixture.scope, .snapshot, now + std.time.ns_per_s));
            try std.testing.expectError(error.InvalidRetainedReadLease, client.renewSnapshot(0));
            try std.testing.expectError(error.InvalidRetainedReadLease, client.renewSnapshot(rpc.max_lease_ms + 1));
            try std.testing.expectEqual(0, fixture.calls);
            try std.testing.expectError(error.DeadlineExceeded, Client.renewRetainedSnapshot(client, 0));
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            try std.testing.expectEqual(0, fixture.calls);
            try Client.renewRetainedSnapshot(client, now + 5 * std.time.ns_per_s);
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            try std.testing.expectEqual(original, client.token);
            try client.renewSnapshot(1000);
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            var pinned = try lifetime.borrow(original, Fixture.scope, .snapshot, now + 2 * std.time.ns_per_s);
            pinned.deinit();
            const calls_before_expiry = fixture.calls;
            client.deadline_ns = 0;
            try std.testing.expectError(error.DeadlineExceeded, client.renewSnapshot(rpc.max_lease_ms));
            try std.testing.expectEqual(calls_before_expiry, fixture.calls);
            client.deadline_ns = request_deadline;
            fixture.lose_renewal = true;
            try std.testing.expectError(error.ConnectionResetByPeer, client.renewSnapshot(rpc.max_lease_ms));
            try std.testing.expect(client.poisoned.load(.acquire));
            const calls = fixture.calls;
            try std.testing.expectError(error.RetainedReadRestartRequired, client.renewSnapshot(rpc.max_lease_ms));
            try std.testing.expectEqual(calls, fixture.calls);
            try std.testing.expectEqual(0, fixture.closed);
            // Cleanup remains available on the poisoned client and never
            // creates a replacement cut after ambiguous renewal delivery.
            Client.close(client);
            client_closed = true;
            try std.testing.expectEqual(1, fixture.closed);
        }

        test "retained read client never replays an ambiguous page request" {
            const Fixture = struct {
                calls: usize = 0,
                fn execute(raw: *anyopaque, _: std.mem.Allocator, _: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    return error.ConnectionResetByPeer;
                }
            };
            var fixture: Fixture = .{};
            const alloc = std.testing.allocator;
            const client = try Client.create(alloc, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "a/b", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
            defer client.destroy();
            client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            try std.testing.expect(std.mem.endsWith(u8, client.uri, "/tables/a%2Fb/retained-read"));
            try std.testing.expectError(error.ConnectionResetByPeer, Client.next(client, alloc, 1, &.{}));
            try std.testing.expectError(error.RetainedReadRestartRequired, Client.next(client, alloc, 1, &.{}));
            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
        }

        test "retained read client never replays an ambiguous page after Execute cancellation" {
            const Fixture = struct {
                stop: std.atomic.Value(bool) = .init(false),
                calls: usize = 0,
                closed: usize = 0,
                deny: bool,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, req.body, .{});
                    defer parsed.deinit();
                    if (parsed.value.operation == .close) {
                        if (req.cancellation != null or req.timeout_ms != 100) return error.InvalidCleanup;
                        self.closed += 1;
                        return error.ConnectionResetByPeer;
                    }
                    if (parsed.value.operation != .next or parsed.value.sequence != 0) return error.UnexpectedRequest;
                    const guard = req.cancellation orelse return error.MissingCancellation;
                    const timeout = req.timeout_ms orelse return error.MissingDeadline;
                    if (timeout == 0 or timeout > 3000 or guard.isCancelled()) return error.InvalidDeadline;
                    self.stop.store(true, .release);
                    if (!guard.isCancelled()) return error.InactiveCancellation;
                    self.calls += 1;
                    if (self.deny) return .{ .status = 403, .body = try a.dupe(u8, ""), .headers = try a.alloc(http.Header, 0) };
                    return error.ConnectionResetByPeer;
                }
            };
            const a = std.testing.allocator;
            for ([_]bool{ false, true }) |deny| {
                var fixture: Fixture = .{ .deny = deny };
                const client = try Client.create(a, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
                client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                const view = client.pages.bind(client, &.{ .next = Client.next, .close = Client.close }, null, null);
                {
                    defer view.deinit();
                    try std.testing.expectError(error.DeadlineExceeded, view.nextControlled(a, 1, &.{ .deadline_ns = 0 }));
                    try std.testing.expect(!client.poisoned.load(.acquire));
                    const current: reads.RelationalReadView.RequestContext = .{
                        .deadline_ns = time.monotonicNs() +| 3 * std.time.ns_per_s,
                        .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fixture.stop),
                    };
                    try std.testing.expectError(if (deny) error.Forbidden else error.Canceled, view.nextControlled(a, 1, &current));
                    try std.testing.expect(client.poisoned.load(.acquire));
                    try std.testing.expectError(error.RetainedReadRestartRequired, view.next(a, 1));
                    try std.testing.expectEqual(1, fixture.calls);
                }
                try std.testing.expectEqual(1, fixture.closed);
            }
        }

        test "retained read client preserves canonical vector normalization and graph failures without replay" {
            const Fixture = struct {
                status: u16,
                body: []const u8,
                ack: bool,
                calls: usize = 0,
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, _: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    const headers = try alloc.alloc(http.Header, @intFromBool(self.ack));
                    if (self.ack) headers[0] = .{
                        .name = try alloc.dupe(u8, metadata.catalog_route_fence_ack_header),
                        .value = try alloc.dupe(u8, metadata.catalog_route_fence_ack_value),
                    };
                    return .{ .status = self.status, .body = try alloc.dupe(u8, self.body), .headers = headers };
                }
            };
            const Case = struct { operation: @FieldType(rpc.Request, "operation") = .normalize, status: u16 = 400, body: []const u8 = "RelationalCheckViolation", ack: bool = true, vector: bool = false, expected: anyerror = error.RetainedReadRestartRequired };
            for ([_]Case{
                .{ .operation = .admit, .status = 503, .body = "NotLeader", .expected = error.ReadUnavailable },
                .{ .operation = .admit, .status = 503, .body = "NotLeader", .ack = false },
                .{ .operation = .capture, .status = 503, .body = "NotLeader" },
                .{ .operation = .next, .status = 503, .body = "NotLeader" },
                .{ .expected = error.RelationalCheckViolation },
                .{ .body = "UniqueConstraintViolation", .expected = error.UniqueConstraintViolation },
                .{ .body = "InvalidBatchRequest", .expected = error.InvalidBatchRequest },
                .{ .status = 403, .body = "RowPolicyDenied", .expected = error.RowPolicyDenied },
                .{ .status = 403, .body = "RowPolicyAuthenticationRequired", .expected = error.RowPolicyAuthenticationRequired },
                .{ .body = "RowPolicyDenied" },
                .{ .status = 500, .body = "OutOfMemory", .expected = error.OutOfMemory },
                .{ .status = 503, .body = "ReadUnavailable", .expected = error.ReadUnavailable },
                .{ .ack = false },
                .{ .status = 409 },
                .{ .body = "RelationalCheckViolation\n" },
                .{ .body = "PrivateProviderSecret" },
                .{ .operation = .graph_page, .status = 403, .body = "Forbidden", .expected = error.Forbidden },
                .{ .operation = .graph_page, .status = 503, .body = "ReadUnavailable", .expected = error.ReadUnavailable },
                .{ .operation = .graph_page, .status = 500, .body = "OutOfMemory", .expected = error.OutOfMemory },
                .{ .operation = .graph_page, .status = 403, .body = "Forbidden", .ack = false, .expected = error.Forbidden },
                .{ .operation = .graph_page, .status = 401, .body = "ReadUnavailable", .expected = error.Forbidden },
                .{ .operation = .graph_open, .status = 403, .body = "CypherSearchUnavailable", .expected = error.Forbidden },
                .{ .operation = .graph_open, .status = 503, .body = "CypherSearchUnavailable", .expected = error.CypherSearchUnavailable },
                .{ .operation = .graph_snapshot, .status = 401, .body = "ReadUnavailable", .ack = false, .expected = error.Forbidden },
                .{ .operation = .graph_invoke, .status = 403, .body = "RowPolicyDenied", .ack = false, .expected = error.RowPolicyDenied },
                .{ .operation = .admit_graph, .status = 403, .body = "RowPolicyAuthenticationRequired", .expected = error.RowPolicyAuthenticationRequired },
                .{ .operation = .open, .vector = true, .status = 403, .body = "IndexRebuilding", .expected = error.Forbidden },
                .{ .operation = .next, .status = 401, .body = "", .ack = false, .expected = error.Forbidden },
                .{ .operation = .graph_page, .status = 409, .body = "Forbidden" },
                .{ .operation = .next },
                .{ .operation = .open },
                .{ .operation = .open, .vector = true, .status = 503, .body = "IndexRebuilding", .expected = error.IndexRebuilding },
                .{ .operation = .open, .vector = true, .status = 503, .body = "IndexRebuilding", .ack = false },
                .{ .operation = .open, .vector = true, .status = 400, .body = "IndexRebuilding" },
                .{ .operation = .open, .vector = true, .status = 503, .body = "RowPolicyDenied" },
                .{ .operation = .open, .status = 503, .body = "IndexRebuilding" },
            }) |case| {
                var fixture: Fixture = .{ .status = case.status, .body = case.body, .ack = case.ack };
                const alloc = std.testing.allocator;
                const client = try Client.create(alloc, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
                defer client.destroy();
                client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                var request: rpc.Request = .{ .operation = case.operation, .schema_version = 5, .token = client.token };
                if (case.vector) request.query = .{ .fields = &.{}, .tenant_vector = .{ .index = "dense", .vector = &.{ 1, 0 }, .k = 1 } };
                try std.testing.expectError(case.expected, client.call(request));
                try std.testing.expect(client.poisoned.load(.acquire));
                try std.testing.expectError(error.RetainedReadRestartRequired, client.call(request));
                try std.testing.expectEqual(@as(usize, 1), fixture.calls);
            }
        }

        test "retained read client requires exact text acknowledgement before rows and cancels ignored predicates" {
            const Fixture = struct {
                mode: u8,
                opens: usize = 0,
                pages: usize = 0,
                cancels: usize = 0,
                cursor_connection: u128 = 0,
                canceled_connection: u128 = 0,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    var reply: rpc.Response = .{ .token = .{ .incarnation = 1, .sequence = 2, .slot = 0 } };
                    switch (parsed.value.operation) {
                        .open_snapshot => {
                            self.cursor_connection = parsed.value.connection;
                            return error.ConnectionResetByPeer;
                        },
                        .open => {
                            self.opens += 1;
                            if (self.mode != 0) {
                                var digest: [32]u8 = @splat(0);
                                if (self.mode == 2) std.crypto.hash.sha2.Sha256.hash(parsed.value.query.?.text_filter.?.query, &digest, .{});
                                reply.text_filter_digest = digest;
                            }
                        },
                        .next => self.pages += 1,
                        .cancel => {
                            self.cancels += 1;
                            self.canceled_connection = parsed.value.connection;
                        },
                        .close => {},
                        else => return error.TestUnexpectedResult,
                    }
                    const body = try std.json.Stringify.valueAlloc(a, reply, .{});
                    errdefer a.free(body);
                    const headers = try a.alloc(http.Header, 1);
                    errdefer a.free(headers);
                    const name = try a.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer a.free(name);
                    headers[0] = .{ .name = name, .value = try a.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = 200, .body = body, .headers = headers };
                }
            };
            const a = std.testing.allocator;
            for (0..3) |mode| {
                var source: Fixture = .{ .mode = @intCast(mode) };
                const client = try Client.create(a, .{ .ptr = &source, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
                defer client.destroy();
                client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                const opts: types.ScanOptions = .{ .relational_query = .{ .fields = &.{}, .auto_index = true, .text_filter = .{ .query = "body:alpha" } } };
                if (mode == 2) {
                    const view = try client.openKind(a, "", "", opts, .open, "");
                    defer view.deinit();
                    try std.testing.expect(view.text_filter_digest != null);
                } else try std.testing.expectError(error.UnsupportedSqlExecution, client.openKind(a, "", "", opts, .open, ""));
                try std.testing.expectEqual(@as(usize, 1), source.opens);
                try std.testing.expectEqual(@as(usize, 0), source.pages);
                try std.testing.expectEqual(@as(usize, if (mode == 2) 0 else 1), source.cancels);
            }
            var lost: Fixture = .{ .mode = 0 };
            const shared = try Client.create(a, .{ .ptr = &lost, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
            defer shared.destroy();
            shared.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            const original_deadline = shared.deadline_ns;
            try std.testing.expectError(error.ConnectionResetByPeer, Client.openSnapshot(shared, a, "", "", .{ .relational_query = .{ .fields = &.{} }, .execution_deadline_ns = time.monotonicNs() + std.time.ns_per_s }));
            try std.testing.expectEqual(original_deadline, shared.deadline_ns);
            try std.testing.expectEqual(1, lost.cancels);
            try std.testing.expect(lost.cursor_connection != 0 and lost.cursor_connection != shared.connection);
            try std.testing.expectEqual(lost.cursor_connection, lost.canceled_connection);
        }

        test "retained read client preserves graph owner diagnostics and retry failures" {
            const Fixture = struct {
                calls: usize = 0,
                failure: anyerror,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, _: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    return .{ .status = rpc.errorStatus(self.failure), .body = try a.dupe(u8, @errorName(self.failure)), .headers = &.{} };
                }
            };
            for (rpc.graph_errors.values()) |failure| {
                var fixture: Fixture = .{ .failure = failure };
                const a = std.testing.allocator;
                const client = try Client.create(a, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
                defer client.destroy();
                try std.testing.expectError(failure, client.call(.{ .operation = .admit_graph, .schema_version = 5 }));
                try std.testing.expectError(error.RetainedReadRestartRequired, client.call(.{ .operation = .admit_graph, .schema_version = 5 }));
                try std.testing.expectEqual(@as(usize, 1), fixture.calls);
            }
            try std.testing.expectEqual(@as(u16, 400), rpc.errorStatus(error.CypherTypeMismatch));
            try std.testing.expectEqual(@as(u16, 503), rpc.errorStatus(error.EnrichmentRetryInProgress));
        }

        test "retained read client scopes graph RPC allocations to the worker" {
            const Fixture = struct {
                expected: std.mem.Allocator,
                independent: bool = false,
                fail: bool = false,
                body_address: usize = 0,
                fn execute(ptr: *anyopaque, a: std.mem.Allocator, _: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(a.ptr == self.expected.ptr and a.vtable == self.expected.vtable);
                    if (self.fail) return error.ConnectionResetByPeer;
                    const owner = if (self.independent) std.testing.allocator else a;
                    const headers = try owner.alloc(http.Header, 1);
                    headers[0] = .{ .name = try owner.dupe(u8, metadata.catalog_route_fence_ack_header), .value = try owner.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    const body = try owner.dupe(u8, "graph-response");
                    self.body_address = @intFromPtr(body.ptr);
                    return .{ .status = 200, .owner_allocator = owner, .headers = headers, .body = body };
                }
            };
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            defer arena.deinit();
            const a = arena.allocator();
            var fixture: Fixture = .{ .expected = a };
            const client = try Client.create(std.testing.allocator, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
            defer client.destroy();
            client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            for ([_]bool{ false, true }) |independent| {
                fixture.independent = independent;
                const bytes = try Client.invokeGraph(client, a, "{}");
                try std.testing.expectEqualStrings("graph-response", bytes);
                try std.testing.expectEqual(!independent, @intFromPtr(bytes.ptr) == fixture.body_address);
                try std.testing.expect(client.alloc.ptr == std.testing.allocator.ptr);
            }
            fixture.fail = true;
            try std.testing.expectError(error.ConnectionResetByPeer, Client.invokeGraph(client, a, "{}"));
            try std.testing.expect(client.alloc.ptr == std.testing.allocator.ptr);
            try std.testing.expect(client.poisoned.load(.acquire));
        }

        test "retained read client round trips owned snapshots and exact typed pages" {
            const Fixture = struct {
                registry_owner: *registry.Registry,
                capture_closed: usize = 0,
                cursor_closed: usize = 0,
                advances: usize = 0,
                fail_delivery: bool = false,
                lose_capture: bool = false,
                const scope = registry.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
                const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
                fn capture(raw: *anyopaque, _: std.mem.Allocator, _: metadata.CatalogRouteFence, _: u64, _: []const u8, _: types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.StatementReadFence {
                    return .{ .ptr = raw, .vtable = &.{ .validate = validate, .open = open, .release = release } };
                }
                pub fn validate(_: *anyopaque) !void {}
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.capture_closed += 1;
                }
                fn open(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
                    try std.testing.expectEqual(@as(?u32, 5), opts.relational_query.?.schema_version);
                    try std.testing.expect(opts.sql_document_preimage and opts.include_content_hashes);
                    try std.testing.expect(opts.include_range_proofs);
                    return .{ .ptr = raw, .vtable = &.{ .next = next, .close = close, .normalize = normalizeWrites, .range_proofs = proofRows } };
                }
                fn proofRows(_: *anyopaque, alloc: std.mem.Allocator) ![]@import("antfly_local_sources").storage_range_protection.Proof {
                    return alloc.dupe(@import("antfly_local_sources").storage_range_protection.Proof, &.{ .{ .bucket = 0, .generation = null }, .{ .bucket = 256, .generation = std.math.maxInt(u64) } });
                }
                fn normalizeWrites(_: *anyopaque, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
                    const result = try alloc.alloc(types.BatchWrite, writes.len);
                    // Fixture uses the owner's temporary arena; production
                    // providers must likewise return owned normalized bytes.
                    for (writes, result) |row, *out| out.* = .{ .key = try alloc.dupe(u8, row.key), .value = try alloc.dupe(u8, row.value), .json_null_fields = try types.cloneJsonNullFields(alloc, row.json_null_fields) };
                    return result;
                }
                fn close(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.cursor_closed += 1;
                }
                fn next(raw: *anyopaque, alloc: std.mem.Allocator, _: u32) !reads.RelationalReadView.Page {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.advances += 1;
                    var arena = std.heap.ArenaAllocator.init(alloc);
                    errdefer arena.deinit();
                    const rows = try arena.allocator().alloc(reads.RelationalReadView.Row, 1);
                    rows[0] = .{ .id = "a", .version = 7, .schema_version = 5, .value = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"n\":9007199254740993,\"j\":null}", .{ .parse_numbers = false }), .sql_nulls = &.{ false, false }, .expected_content_digest = @splat(17), .document = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), "{\"n\":9007199254740993,\"extra\":{\"retained\":true}}", .{ .parse_numbers = false }) };
                    return .{ .arena = arena, .rows = rows, .after = null };
                }
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, alloc, request.body, .{ .parse_numbers = false });
                    defer parsed.deinit();
                    if (parsed.value.operation == .next)
                        try std.testing.expectEqualStrings(@import("retained_read_page.zig").media_type, request.header("accept") orelse return error.MissingPageMediaType);
                    const body = try rpc.execute(alloc, .{ .registry = self.registry_owner, .source = .{ .ptr = self, .route_fence = route, .remote_statement_fences_safe = true, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } } }, scope, "rows", parsed.value);
                    errdefer alloc.free(body);
                    if ((self.fail_delivery and parsed.value.operation == .next) or (self.lose_capture and parsed.value.operation == .capture)) return error.ConnectionResetByPeer;
                    const headers = try alloc.alloc(http.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer alloc.free(name);
                    headers[0] = .{ .name = name, .value = try alloc.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = 200, .body = body, .headers = headers };
                }
            };
            const alloc = std.testing.allocator;
            var lifetime = try registry.Registry.init(alloc, std.testing.io, 1, 8, 8, 30 * std.time.ns_per_s);
            defer lifetime.deinit();
            var fixture: Fixture = .{ .registry_owner = &lifetime };
            const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
            const fence = (try Client.capture(alloc, executor, "http://peer", "rows", Fixture.route, 5, null)).?;
            const view = try fence.open(alloc, "", "", .{ .relational_query = .{ .fields = &.{ "n", "j" } }, .sql_document_preimage = true, .include_content_hashes = true, .include_range_proofs = true });
            try fence.validate();
            fence.deinit();
            try std.testing.expectEqual(@as(usize, 1), fixture.capture_closed);
            const proofs = try view.rangeProofs(alloc);
            defer alloc.free(proofs);
            try std.testing.expectEqual(@as(usize, 2), proofs.len);
            try std.testing.expectEqual(null, proofs[0].generation);
            try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), proofs[1].generation);
            var page = try view.next(alloc, 1);
            defer page.deinit();
            try std.testing.expect(page.rows[0].typed_cells != null);
            try std.testing.expectEqualStrings("9007199254740993", (try page.rows[0].cell("n")).value.number_string);
            try std.testing.expect(!(try page.rows[0].cell("j")).sql_null);
            try std.testing.expectEqual(@as([32]u8, @splat(17)), page.rows[0].expected_content_digest.?);
            try std.testing.expectEqualStrings("9007199254740993", page.rows[0].document.?.object.get("n").?.number_string);
            try std.testing.expect(page.rows[0].document.?.object.get("extra").?.object.get("retained").?.bool);
            var normalized_arena = std.heap.ArenaAllocator.init(alloc);
            defer normalized_arena.deinit();
            const normalized = try view.normalize(normalized_arena.allocator(), &.{.{ .key = "a", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }});
            try std.testing.expectEqualStrings("a", normalized[0].key);
            try std.testing.expectEqualStrings("{\"j\":null}", normalized[0].value);
            try std.testing.expectEqualStrings("j", normalized[0].json_null_fields[0]);
            fixture.fail_delivery = true;
            try std.testing.expectError(error.ConnectionResetByPeer, view.next(alloc, 1));
            try std.testing.expectError(error.RetainedReadRestartRequired, view.next(alloc, 1));
            try std.testing.expectEqual(@as(usize, 2), fixture.advances);
            view.deinit();
            try std.testing.expectEqual(@as(usize, 1), fixture.cursor_closed);
            // Capture completed on the owner, but its token never reached the
            // caller. Scoped connection cancellation promptly releases it.
            fixture.lose_capture = true;
            try std.testing.expectError(error.ConnectionResetByPeer, Client.capture(alloc, executor, "http://peer", "rows", Fixture.route, 5, null));
            try std.testing.expectEqual(@as(usize, 2), fixture.capture_closed);
        }
    };
}
