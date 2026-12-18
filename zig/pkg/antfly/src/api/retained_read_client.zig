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

/// Owns endpoint and catalog capability bytes. Executor must be a stable
/// server-owned authenticated transport, never a stack-built hosted adapter.
pub const Client = struct {
    alloc: std.mem.Allocator,
    executor: http.RequestExecutor,
    uri: []u8,
    route: []u8,
    schema_version: u32,
    deadline_ns: u64,
    ranked_admission_deadline_ns: ?u64 = null,
    token: registry.Token,
    connection: u128,
    sequence: u64 = 0,
    // Borrow only for the statement fence lifetime. Child snapshots and
    // cleanup RPCs must never inherit the originating request's signal.
    fence_cancellation: @import("antfly_cancellation").CancellationToken = .none,
    poisoned: bool = false,
    cleanup_timeout_ms: u32 = 100,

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
        const clock = executor.clock_io orelse return error.ReadUnavailable;
        var receiver = try clock.receive();
        var nonce: [16]u8 = undefined;
        try receiver.io().randomSecure(&nonce);
        const connection = std.mem.readInt(u128, &nonce, .little);
        if (connection == 0) return error.ReadUnavailable;
        self.* = .{ .alloc = alloc, .executor = executor, .uri = uri, .route = encoded_route, .schema_version = schema_version, .deadline_ns = deadline_ns orelse time.monotonicNs() +| 30 * std.time.ns_per_s, .token = undefined, .connection = connection };
        return self;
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
        var response = try self.callAllocWithCancellation(self.alloc, .{ .operation = .admit, .schema_version = schema_version }, route.admission_cancellation);
        defer response.deinit(alloc);
    }

    pub fn admitGraph(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !void {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        defer self.destroy();
        var response = try self.call(.{ .operation = .admit_graph, .schema_version = schema_version, .lease_ms = rpc.max_lease_ms });
        defer response.deinit(alloc);
    }

    /// Adapt a retained transport capture to a coordinator barrier. Keep
    /// storage stable until release. This only proves overlap, and does
    /// not authorize an unfenced remote search as a ranked pin.
    pub const Ranked = struct {
        const sc = @import("search_cohort.zig");
        const Stats = @FieldType(types.SearchRequest, "distributed_text_stats");
        pub const Component = struct { field: ?[]const u8, stats: Stats };
        client: *Client,
        proof: sc.Proof,
        pinned: bool = false,
        placement_supported: bool = false,
        background_supported: bool = false,
        window_capability: u64 = 0,
        reserved: bool = false,
        cancelled: ?@import("antfly_cancellation").CancellationToken = null,

        pub fn deinit(self: *@This()) void {
            Client.close(self.client);
            self.* = undefined;
        }

        fn invoke(self: *@This(), a: std.mem.Allocator, request: rpc.Request) !http.HttpResponse {
            if (self.cancelled) |token| try token.check();
            var response = try self.client.callAllocWithCancellation(a, request, self.cancelled);
            errdefer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            if (time.monotonicNs() >= self.client.rpcDeadline(request)) return error.DeadlineExceeded;
            return response;
        }

        pub fn prepare(a: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema: u32, body: []const u8, deadline: ?u64, admission_deadline_ns: ?u64, cancellation: ?@import("antfly_cancellation").CancellationToken) !@This() {
            const client = try Client.create(a, executor, base_uri, table, route, schema, deadline);
            errdefer client.destroy();
            errdefer client.cancelUnknown();
            client.ranked_admission_deadline_ns = admission_deadline_ns;
            var value = @This(){ .client = client, .cancelled = cancellation, .proof = .{ .table_id = route.table_id, .group_id = route.route.group_id, .topology_epoch = route.topology_epoch, .schema_version = schema, .read_revision = 0, .target_revision = 0, .identity_generation = 0 } };
            const ttl = @min(rpc.max_lease_ms, @max(1, (client.deadline_ns -| time.monotonicNs()) / std.time.ns_per_ms));
            var response = try value.invoke(a, .{ .operation = .ranked_prepare, .schema_version = schema, .connection = client.connection, .lease_ms = @intCast(ttl), .ranked_body = body });
            defer response.deinit(a);
            var parsed = try std.json.parseFromSlice(rpc.Response, a, response.body, .{});
            defer parsed.deinit();
            client.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
            value.placement_supported = (parsed.value.sequence & rpc.ranked_placement_capability) != 0;
            value.window_capability = parsed.value.sequence & rpc.ranked_window_capability;
            value.background_supported = (parsed.value.sequence & rpc.ranked_background_capability) != 0;
            return value;
        }

        pub fn pin(self: *@This(), fence: reads.StatementReadFence) !void {
            if (self.pinned or fence.vtable.validate != &Client.validate) return error.RetainedReadSequenceMismatch;
            const short: *Client = @ptrCast(@alignCast(fence.ptr));
            const c = self.client;
            if (!std.mem.eql(u8, c.uri, short.uri) or !std.mem.eql(u8, c.route, short.route) or c.schema_version != short.schema_version) return error.RetainedReadScopeChanged;
            errdefer c.poisoned = true;
            var response = try self.invoke(c.alloc, .{ .operation = .ranked_pin, .sequence = self.window_capability, .schema_version = c.schema_version, .token = c.token, .ranked_capture = short.token });
            defer response.deinit(c.alloc);
            var parsed = try std.json.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            const revision = parsed.value.ranked_revision orelse return error.InvalidRetainedReadResponse;
            if (revision.read_revision > revision.target_revision or (revision.read_revision < revision.target_revision and revision.publication == null)) return error.CatalogGenerationChanged;
            if (c.schema_version != 0 and revision.schema_version != c.schema_version) return error.SchemaVersionChanged;
            self.reserved = revision.reserved;
            self.proof.schema_version = revision.schema_version;
            self.proof.read_revision = revision.read_revision;
            self.proof.target_revision = revision.target_revision;
            self.proof.identity_generation = revision.identity_generation;
            self.proof.target_identity_generation = revision.target_identity_generation;
            self.proof.projection_ready = revision.projection_ready;
            self.proof.range_digest = revision.range_digest;
            self.proof.publication = revision.publication;
            self.proof.sequence_domain = revision.sequence_domain;
            self.proof.visibility_window = revision.visibility_window;
            self.pinned = true;
        }

        pub fn alignReserved(self: *@This()) !bool {
            if (!self.reserved) return false;
            const c = self.client;
            var response = try self.invoke(c.alloc, .{ .operation = .ranked_align, .schema_version = c.schema_version, .token = c.token });
            defer response.deinit(c.alloc);
            var parsed = try std.json.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            const aligned = parsed.value.ranked_revision orelse return false;
            if (aligned.read_revision != self.proof.target_revision or aligned.target_revision != self.proof.target_revision or
                aligned.identity_generation != (try self.proof.fencedIdentity()) or
                (aligned.target_identity_generation orelse aligned.identity_generation) != aligned.identity_generation or
                !std.meta.eql(aligned.sequence_domain, self.proof.sequence_domain) or
                aligned.schema_version != self.proof.schema_version or !std.meta.eql(aligned.publication, self.proof.publication) or
                !std.meta.eql(aligned.range_digest, self.proof.range_digest orelse return error.CatalogGenerationChanged)) return error.CatalogGenerationChanged;
            self.proof.visibility_window = null;
            self.proof.read_revision = aligned.read_revision;
            self.proof.identity_generation = aligned.identity_generation;
            self.reserved = false;
            return true;
        }

        pub fn retainedPlacement(self: *@This()) !?sc.Placement {
            return self.placementUntil(self.client.ranked_admission_deadline_ns orelse self.client.deadline_ns);
        }

        pub fn placementUntil(self: *@This(), until: u64) !?sc.Placement {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            if (!self.placement_supported) return null;
            const c = self.client;
            // A placement lookup only borrows the pin. It cannot move a
            // cursor or change the retained resource. Keep a failed probe
            // local to this one RPC. Execution still validates the original
            // owner and current authorization independently.
            var probe = c.*;
            // Recovery uses the admission deadline. Terminal sampling
            // instead gets a short share of the remaining execution budget.
            probe.ranked_admission_deadline_ns = until;
            probe.deadline_ns = @min(probe.deadline_ns, until);
            var reader = self.*;
            reader.client = &probe;
            var response = try reader.invoke(c.alloc, .{ .operation = .ranked_placement, .schema_version = c.schema_version, .token = c.token });
            defer response.deinit(c.alloc);
            var parsed = try std.json.parseFromSlice(?sc.Placement, c.alloc, response.body, .{});
            defer parsed.deinit();
            return parsed.value;
        }

        pub fn validateCurrent(self: *@This()) !void {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(c.alloc, .{ .operation = .ranked_validate, .schema_version = c.schema_version, .token = c.token });
            defer response.deinit(c.alloc);
            var parsed = try std.json.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            if (parsed.value.busy or parsed.value.token != null) return error.InvalidRetainedReadResponse;
        }

        pub fn component(self: *@This(), a: std.mem.Allocator, i: usize) !std.json.Parsed(Component) {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_stats, .schema_version = c.schema_version, .token = c.token, .ranked_component = i });
            defer response.deinit(a);
            return std.json.parseFromSlice(Component, a, response.body, .{ .allocate = .alloc_always });
        }

        pub fn temporalReduce(self: *@This(), a: std.mem.Allocator, shards: ?[]const u8) ![]u8 {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_temporal, .schema_version = c.schema_version, .token = c.token, .temporal_shards = shards });
            defer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            return a.dupe(u8, response.body);
        }
        pub fn backgroundCounts(self: *@This(), a: std.mem.Allocator, candidates: ?[]const u8) ![]u8 {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            if (!self.background_supported) return error.UnsupportedQueryRequest;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_background, .schema_version = c.schema_version, .token = c.token, .ranked_body = candidates });
            defer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            return a.dupe(u8, response.body);
        }
        pub fn search(self: *@This(), a: std.mem.Allocator, lists: []const Stats) !types.SearchResult {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_search, .schema_version = c.schema_version, .token = c.token, .ranked_lists = lists });
            defer response.deinit(a);
            var result = try @import("antfly_local_sources").api_local_query_contract.parsePinnedSearchResult(a, response.body, self.proof.read_revision, self.proof.target_revision);
            errdefer result.deinit();
            if (self.cancelled) |token| try token.check();
            return result;
        }
    };

    pub fn fenceCleanupTimeout(fence: reads.StatementReadFence) *u32 {
        std.debug.assert(fence.vtable.validate == &Client.validate);
        const client: *Client = @ptrCast(@alignCast(fence.ptr));
        return &client.cleanup_timeout_ms;
    }

    pub fn captureSearchFence(storage: *reads.StatementReadFence, alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !?@import("search_cohort.zig").Fence {
        storage.* = (try capture(alloc, executor, base_uri, table, route, schema_version, deadline_ns)) orelse return null;
        const Adapter = struct {
            fn check(raw: *anyopaque) !void {
                const fence: *reads.StatementReadFence = @ptrCast(@alignCast(raw));
                try fence.validate();
            }

            fn release(raw: *anyopaque) void {
                const fence: *reads.StatementReadFence = @ptrCast(@alignCast(raw));
                fence.deinit();
                fence.* = undefined;
            }
        };
        return .{ .ptr = storage, .remote = true, .cleanup_timeout_ms = fenceCleanupTimeout(storage.*), .validate_fn = Adapter.check, .release_fn = Adapter.release };
    }

    pub fn capture(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !?reads.StatementReadFence {
        return captureFor(alloc, executor, base_uri, table, route, schema_version, deadline_ns, false);
    }

    pub fn captureFor(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64, ranked_only: bool) !?reads.StatementReadFence {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        errdefer self.destroy();
        errdefer self.cancelUnknown();
        self.fence_cancellation = route.admission_cancellation;
        // A lost reply can also lose cancellation. Limit the owner's
        // orphaned apply fence to the remaining admission budget.
        const remaining = self.deadline_ns -| time.monotonicNs();
        if (remaining == 0) return error.DeadlineExceeded;
        const lease_ms = @min(5000, @max(1, remaining / std.time.ns_per_ms));
        var response = try self.callAllocWithCancellation(self.alloc, .{ .operation = if (ranked_only and route.statement_timeline != null) .ranked_fence else .capture, .schema_version = schema_version, .lease_ms = @intCast(lease_ms), .connection = self.connection }, self.fence_cancellation);
        defer response.deinit(alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        if (parsed.value.busy and parsed.value.token == null) {
            self.destroy();
            return null;
        }
        self.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        return .{ .graph_finalizes_validation = true, .ptr = self, .vtable = &.{ .validate = validate, .open = open, .capture_snapshot = captureSnapshot, .capture_graph = captureGraph, .release = close } };
    }

    fn call(self: *Client, request: rpc.Request) !http.HttpResponse {
        return self.callAlloc(self.alloc, request);
    }

    fn callAlloc(self: *Client, a: std.mem.Allocator, request: rpc.Request) !http.HttpResponse {
        return self.callAllocWithCancellation(a, request, null);
    }
    // Admission polls share a single time budget. Ranking, hydration and
    // the owner's retained lease still have the caller's execution deadline.
    fn rpcDeadline(self: *const Client, request: rpc.Request) u64 {
        return switch (request.operation) {
            .ranked_prepare, .ranked_pin, .ranked_align, .ranked_placement => @min(self.deadline_ns, self.ranked_admission_deadline_ns orelse self.deadline_ns),
            else => self.deadline_ns,
        };
    }

    fn callAllocWithCancellation(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken) !http.HttpResponse {
        var cancellation: ?http.RequestCancellation = if (token) |value| http.RequestCancellation.fromToken(value) else null;
        const cleanup = request.operation == .close or request.operation == .cancel;
        if (self.poisoned and !cleanup) return error.RetainedReadRestartRequired;
        const now = time.monotonicNs();
        const deadline = self.rpcDeadline(request);
        if (now >= deadline and !cleanup) return error.DeadlineExceeded;
        const timeout: u32 = if (cleanup) self.cleanup_timeout_ms else @intCast(@max(1, @min(5000, (deadline -| now) / std.time.ns_per_ms)));
        const body = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(body);
        if (body.len > rpc.max_request_bytes) return error.InvalidRetainedReadQuery;
        var timeout_buffer: [16]u8 = undefined;
        const headers = [_]http.RequestHeader{
            .{ .name = "accept", .value = @import("retained_read_page.zig").compact_media_type },
            .{ .name = metadata.catalog_route_fence_header, .value = self.route },
            .{ .name = metadata.catalog_route_deadline_ms_header, .value = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout}) },
        };
        // NEVER retry: capture/open may have allocated a capability; next may
        // already have advanced. Unknown handles are bounded by owner expiry.
        var response = self.executor.execute(a, .{ .method = .POST, .uri = self.uri, .headers = &headers, .content_type = "application/json", .body = body, .timeout_ms = timeout, .cancellation = if (cancellation) |*value| value else null, .max_response_bytes = rpc.max_response_bytes }) catch |err| {
            self.poisoned = true;
            return err;
        };
        errdefer response.deinit(a);
        // This negative capability response is safe to classify without a
        // success acknowledgement. It authorizes no cursor/page reuse: the
        // caller must release captures and explicitly activate via Raft.
        if (response.status == 409 and std.mem.eql(u8, response.body, "SqlRangeTrackingRequired")) {
            self.poisoned = true;
            return error.SqlRangeTrackingRequired;
        }
        if (response.status == 503 and std.mem.eql(u8, response.body, "NotLeader")) {
            self.poisoned = true;
            return error.NotLeader;
        }
        if (response.status == 503 and std.mem.eql(u8, response.body, "ReadUnavailable")) {
            self.poisoned = true;
            return error.ReadUnavailable;
        }
        if (response.status != 200) if (rpc.graph_errors.get(response.body)) |err| {
            self.poisoned = true;
            return err;
        };
        if (response.status != 200 or !std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value)) {
            const reason = if (response.status != 200 and response.body.len <= 96) known_error: {
                for (response.body) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '_') break :known_error "unclassified";
                break :known_error response.body;
            } else "unclassified";
            std.log.warn("retained read rejected operation={s} status={} catalog_ack={} reason={s}", .{ @tagName(request.operation), response.status, std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value), reason });
            self.poisoned = true;
            return error.RetainedReadRestartRequired;
        }
        if (request.privacy_policy_version) |version| if (!std.mem.allEqual(u8, &version, 0)) {
            if (!std.mem.eql(u8, response.header("X-Antfly-Privacy-Fence") orelse "", &version)) {
                self.poisoned = true;
                return error.RetainedReadRestartRequired;
            }
        };
        return response;
    }

    pub fn validate(ptr: *anyopaque) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.callAllocWithCancellation(self.alloc, .{ .operation = .validate, .schema_version = self.schema_version, .token = self.token }, self.fence_cancellation);
        defer response.deinit(self.alloc);
    }

    fn captureSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .snapshot, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = rpc.max_lease_ms });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        const token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        errdefer self.releaseRemote(.{ .operation = .close, .schema_version = self.schema_version, .token = token });
        const snapshot = try alloc.create(Client);
        errdefer alloc.destroy(snapshot);
        const uri = try alloc.dupe(u8, self.uri);
        errdefer alloc.free(uri);
        const route = try alloc.dupe(u8, self.route);
        errdefer alloc.free(route);
        snapshot.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = self.deadline_ns, .token = token, .connection = self.connection };
        return .{ .ptr = snapshot, .vtable = &.{ .open = openSnapshot, .release = close } };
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

    fn openSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        const self: *Client = @ptrCast(@alignCast(ptr));
        return self.openKind(alloc, from, to, opts, .open_snapshot, "");
    }

    fn openKind(self: *Client, alloc: std.mem.Allocator, from: []const u8, to: []const u8, opts: types.ScanOptions, kind: @FieldType(rpc.Request, "operation"), table: []const u8) !reads.RelationalReadView {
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
        errdefer self.cancelUnknown();
        var response = try self.call(.{ .operation = kind, .graph_table = table, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = rpc.max_lease_ms, .from = from, .to = to, .query = query, .filter_query_json = opts.filter_query_json, .inclusive_from = opts.inclusive_from, .exclusive_to = opts.exclusive_to, .sql_document_preimage = opts.sql_document_preimage, .include_content_hashes = opts.include_content_hashes, .include_range_proofs = opts.include_range_proofs, .row_policy_principal_proof = opts.row_policy_principal_proof, .row_policy_database = opts.row_policy_database, .privacy_policy_version = opts.privacy_policy_version });
        defer response.deinit(self.alloc);
        var parsed = try std.json.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        cursor.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = self.deadline_ns, .token = parsed.value.token orelse return error.InvalidRetainedReadResponse, .connection = self.connection };
        return .{ .ptr = cursor, .vtable = &.{ .next = next, .close = close, .normalize = normalize, .range_proofs = rangeProofs } };
    }

    fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32) !reads.RelationalReadView.Page {
        const self: *Client = @ptrCast(@alignCast(ptr));
        errdefer self.poisoned = true;
        var response = try self.call(.{ .operation = .next, .schema_version = self.schema_version, .token = self.token, .sequence = self.sequence, .limit = limit });
        defer response.deinit(self.alloc);
        const page = try rpc.decodePage(alloc, response.body, self.sequence, self.schema_version, limit);
        self.sequence += 1;
        return page;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        self.releaseRemote(.{ .operation = .close, .schema_version = self.schema_version, .token = self.token });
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

    // A request that exhausted its arena must still be able to retire its
    // owner handles. Only cleanup may draw on this separate transport budget.
    fn releaseRemote(self: *Client, request: rpc.Request) void {
        std.debug.assert(request.operation == .close or request.operation == .cancel);
        var memory: @import("antfly_local_sources").sql_memory_budget = .{
            .backing = if (@import("builtin").is_test) std.testing.allocator else @import("antfly_platform").allocator.processAllocator(std.heap.smp_allocator),
            .limit = 1024 * 1024,
        };
        const a = memory.allocator();
        var response = self.callAlloc(a, request) catch return;
        response.deinit(a);
    }

    fn cancelUnknown(self: *Client) void {
        self.releaseRemote(.{ .operation = .cancel, .schema_version = self.schema_version, .connection = self.connection });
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
        test "retained read client search cohort forwards cancellation during admission capture and validation but still cancels unknown handles" {
            const Probe = struct {
                signal: std.atomic.Value(bool) = .init(false),
                interrupted: usize = 0,
                cleanups: usize = 0,

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const probe: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    if (parsed.value.operation == .cancel or parsed.value.operation == .close) {
                        try std.testing.expect(request.cancellation == null);
                        probe.cleanups += 1;
                        return error.ConnectionResetByPeer;
                    }
                    if (parsed.value.operation == .capture)
                        try std.testing.expect(parsed.value.lease_ms > 0 and parsed.value.lease_ms <= 500);
                    const signal = request.cancellation orelse return error.MissingCancellation;
                    try std.testing.expect(!signal.isCancelled());
                    probe.signal.store(true, .release);
                    try std.testing.expect(signal.isCancelled());
                    probe.interrupted += 1;
                    return error.Cancelled;
                }
            };
            var probe: Probe = .{};
            const a = std.testing.allocator;
            const executor = http.RequestExecutor{ .ptr = &probe, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Probe.execute } };
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } }, .admission_cancellation = .fromAtomic(&probe.signal) };
            try std.testing.expectError(error.Cancelled, Client.admit(a, executor, "http://peer", "docs", route, 5, null));
            probe.signal.store(false, .release);
            try std.testing.expectError(error.Cancelled, Client.capture(a, executor, "http://peer", "docs", route, 5, time.monotonicNs() +| 500 * std.time.ns_per_ms));
            probe.signal.store(false, .release);
            const client = try Client.create(a, executor, "http://peer", "docs", route, 5, null);
            defer client.destroy();
            client.fence_cancellation = route.admission_cancellation;
            client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            try std.testing.expectError(error.Cancelled, Client.validate(client));
            try std.testing.expectEqual(@as(usize, 3), probe.interrupted);
            try std.testing.expectEqual(@as(usize, 1), probe.cleanups);
            // The cancelled call above poisons its transport. Check the
            // independent deadline path on a newly admitted client.
            const fresh = try Client.create(a, executor, "http://peer", "docs", route, 5, null);
            defer fresh.destroy();
            const execution = fresh.deadline_ns;
            fresh.ranked_admission_deadline_ns = 0;
            var ranked = Client.Ranked{ .client = fresh, .proof = undefined, .pinned = true };
            // An old owner never advertises placement. Even with a spent
            // admission deadline an unsupported probe makes no RPC.
            try std.testing.expect(try ranked.retainedPlacement() == null);
            try std.testing.expectError(error.UnsupportedQueryRequest, ranked.backgroundCounts(a, null));
            try std.testing.expectError(error.UnsupportedQueryRequest, ranked.backgroundCounts(a, "[]"));
            try std.testing.expectEqual(execution, fresh.rpcDeadline(.{ .operation = .ranked_background, .schema_version = 5 }));
            ranked.placement_supported = true;
            try std.testing.expectError(error.DeadlineExceeded, ranked.retainedPlacement());
            for ([_]@FieldType(rpc.Request, "operation"){ .ranked_prepare, .ranked_pin, .ranked_align }) |operation| {
                try std.testing.expectError(error.DeadlineExceeded, ranked.invoke(a, .{ .operation = operation, .schema_version = 5 }));
                try std.testing.expectEqual(execution, fresh.rpcDeadline(.{ .operation = .ranked_search, .schema_version = 5 }));
            }
            var exhausted = std.heap.FixedBufferAllocator.init(&.{});
            var copy = client.*;
            copy.alloc = exhausted.allocator();
            copy.cancelUnknown();
            copy.releaseRemote(.{ .operation = .close, .token = copy.token, .schema_version = copy.schema_version });
            try std.testing.expectEqual(@as(usize, 3), probe.cleanups);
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
            var ranked = Client.Ranked{ .client = client, .proof = undefined, .pinned = true, .placement_supported = true };
            try std.testing.expectError(error.DeadlineExceeded, ranked.placementUntil(0));
            try std.testing.expectEqual(0, fixture.calls);
            try std.testing.expectError(error.ConnectionResetByPeer, ranked.retainedPlacement());
            try std.testing.expect(!client.poisoned);
            try std.testing.expectEqual(1, fixture.calls);
            fixture.calls = 0;
            try std.testing.expectError(error.ConnectionResetByPeer, Client.next(client, alloc, 1));
            try std.testing.expectError(error.RetainedReadRestartRequired, Client.next(client, alloc, 1));
            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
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
            try std.testing.expect(client.poisoned);
        }

        test "retained read client round trips owned snapshots and exact typed pages" {
            const Fixture = struct {
                registry_owner: *registry.Registry,
                capture_closed: usize = 0,
                cursor_closed: usize = 0,
                advances: usize = 0,
                fail_delivery: bool = false,
                lose_capture: bool = false,
                legacy_pages: bool = false,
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
                    var native: @import("retained_read_page.zig").Format = .json;
                    for (request.headers) |header| if (std.ascii.eqlIgnoreCase(header.name, "accept")) {
                        native = @import("retained_read_page.zig").formatForAccept(header.value);
                    };
                    if (self.legacy_pages) native = .json; // Older owners ignore the v2 Accept value.
                    const body = try rpc.executeWithCodec(alloc, .{ .registry = self.registry_owner, .source = .{ .ptr = self, .route_fence = route, .remote_statement_fences_safe = true, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } } }, scope, "rows", parsed.value, native);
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
            var fence: reads.StatementReadFence = undefined;
            const barrier = (try Client.captureSearchFence(&fence, alloc, executor, "http://peer", "rows", Fixture.route, 5, null)).?;
            const view = try fence.open(alloc, "", "", .{ .relational_query = .{ .fields = &.{ "n", "j" } }, .sql_document_preimage = true, .include_content_hashes = true, .include_range_proofs = true });
            try barrier.validate_fn(barrier.ptr);
            barrier.release_fn(barrier.ptr);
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
            fixture.legacy_pages = true;
            var legacy_page = try view.next(alloc, 1);
            defer legacy_page.deinit();
            try std.testing.expect(legacy_page.rows[0].typed_cells == null);
            try std.testing.expectEqualStrings("9007199254740993", (try legacy_page.rows[0].cell("n")).value.number_string);
            try std.testing.expect(!(try legacy_page.rows[0].cell("j")).sql_null);
            var normalized_arena = std.heap.ArenaAllocator.init(alloc);
            defer normalized_arena.deinit();
            const normalized = try view.normalize(normalized_arena.allocator(), &.{.{ .key = "a", .value = "{\"j\":null}", .json_null_fields = &.{"j"} }});
            try std.testing.expectEqualStrings("a", normalized[0].key);
            try std.testing.expectEqualStrings("{\"j\":null}", normalized[0].value);
            try std.testing.expectEqualStrings("j", normalized[0].json_null_fields[0]);
            fixture.fail_delivery = true;
            try std.testing.expectError(error.ConnectionResetByPeer, view.next(alloc, 1));
            try std.testing.expectError(error.RetainedReadRestartRequired, view.next(alloc, 1));
            try std.testing.expectEqual(@as(usize, 3), fixture.advances);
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
