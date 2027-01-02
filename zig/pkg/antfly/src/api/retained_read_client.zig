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
const rpc = @import("retained_read_rpc.zig");
const registry = @import("../storage/retained_read_registry.zig");
const reads = @import("antfly_local_sources").api_table_read_source;
const types = @import("antfly_local_sources").storage_db_types;
const metadata = @import("../metadata/api.zig");
const http = @import("antfly_local_sources").common_http_http_common;
const time = @import("antfly_platform").time;

// A negative prepare or pin still precedes execution. Poison and
// release that handle. Only the enclosing admission loop may acquire
// a fresh cohort, never resend an RPC on the existing handle.

fn unpublishedAdmissionError(operation: @FieldType(rpc.Request, "operation"), status: u16, acknowledged: bool, body: []const u8) ?anyerror {
    if (!acknowledged) return null;
    // A deterministic shape rejection during pinning is terminal. Preserve
    // the same failure as a local reader, without treating an ambiguous
    // transport response or a failure after evaluation as a new admission.
    if (operation == .ranked_prepare or operation == .ranked_pin) {
        if (status == 422) if (@import("query_capability_errors.zig").decode(body)) |reason| return reason;
        inline for (.{ error.InvalidQueryRequest, error.UnsupportedQueryRequest }) |failure| {
            if (status == rpc.errorStatus(failure) and std.mem.eql(u8, body, @errorName(failure))) return failure;
        }
    }
    if (status != 503) return null;
    // Only an acknowledged rejection *before* the fence is issued can
    // trigger owner rediscovery. A prepared handle is always discarded.
    // Never reinterpret a failed cursor or an ambiguous delivery as a miss.
    if (operation == .admit or operation == .ranked_prepare or operation == .ranked_fence) {
        inline for (.{ error.UnknownGroup, error.StorageReadTemporarilyUnavailable, error.NotLeader, error.GroupLeaderUnavailable, error.LeaderUnavailable }) |failure| {
            if (std.mem.eql(u8, body, @errorName(failure))) return failure;
        }
    }
    // During admission the owner can explicitly decline a pin while
    // replay catches up. Preserve that signal under the statement deadline.
    // Never use it to replay evaluation, an advanced page or lost traffic.
    switch (operation) {
        .admit, .ranked_prepare, .ranked_fence, .ranked_pin => {
            inline for (.{ error.IndexRebuilding, error.Backpressured }) |failure| {
                if (std.mem.eql(u8, body, @errorName(failure))) return failure;
            }
        },
        else => {},
    }
    if (!std.mem.eql(u8, body, "ReadUnavailable")) return null;
    return switch (operation) {
        .admit, .admit_graph, .capture, .ranked_prepare, .ranked_fence, .ranked_pin, .validate, .snapshot, .open => error.ReadUnavailable,
        // These operations can run after query evaluation/row delivery. A
        // negative reply never authorizes replay of an advanced cursor.
        .open_snapshot, .open_frozen, .next, .normalize, .range_proofs, .close, .cancel, .renew_snapshot, .graph_page, .graph_snapshot, .graph_invoke, .graph_open, .ranked_stats, .ranked_search, .ranked_temporal, .ranked_validate, .ranked_align, .ranked_placement, .ranked_background, .ranked_bind_scope, .ranked_graph_keys => null,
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
    sql_admission_deadline_ns: ?u64 = null,
    ranked_admission_deadline_ns: ?u64 = null,
    token: registry.Token,
    connection: u128,
    sequence: u64 = 0,
    // Borrow only for the statement fence lifetime. Child snapshots and
    // cleanup RPCs must never inherit the originating request's signal.
    fence_cancellation: @import("antfly_cancellation").CancellationToken = .none,
    // Snapshot renewal, graph pagination and statement forks may overlap.
    // A failed transport permanently invalidates the shared capability.
    poisoned: std.atomic.Value(bool) = .init(false),
    pages: reads.RelationalReadView.Controlled = undefined,
    cleanup_timeout_ms: u32 = 100,
    cleanup_next: ?*Client = null,
    native_descriptor: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    owner_minter: ?@import("antfly_local_sources").common_relation_owner_authority.Minter = null,
    table_id: u64 = 0,
    group_id: u64 = 0,
    telemetry_statement_id: u128 = 0,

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
        return admitInPhase(alloc, executor, base_uri, table, route, schema_version, deadline_ns, 0, .ordinary);
    }

    pub fn admitStatement(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !void {
        var admission: SqlAdmission = .{};
        admitInPhase(alloc, executor, base_uri, table, route, schema_version, deadline_ns, 0, .{ .sql_admission = &admission }) catch |err| return admission.failure(route, err);
    }

    pub fn admitInPhase(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64, statement_id: u128, phase: CallPhase) !void {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadline_ns);
        defer self.destroy();
        self.telemetry_statement_id = statement_id;
        const request = rpc.Request{ .operation = .admit, .schema_version = schema_version };
        if (phase == .sql_admission) try route.admission_cancellation.check();
        var response = try self.callInPhase(alloc, request, route.admission_cancellation, self.rpcDeadline(request), null, phase);
        defer response.deinit(alloc);
        if (phase == .sql_admission) try self.checkDelivery(self.rpcDeadline(request), route.admission_cancellation);
    }

    pub fn openFrozen(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, binding: reads.FrozenBinding, from: []const u8, to: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
        if (opts.required_sql_indexes.len != 0 or opts.sql_document_preimage or opts.include_range_proofs) return error.InvalidRetainedReadQuery;
        const self = try create(alloc, executor, base_uri, table, route, schema_version, opts.execution_deadline_ns);
        errdefer self.destroy();
        const query = opts.relational_query orelse return error.InvalidRetainedReadQuery;
        if (opts.cancellation) |token| try token.check();
        const lease = try executionLeaseMs(self.deadline_ns, rpc.max_lease_ms);
        errdefer self.cancelUnknown();
        var response = try self.callWithCancellation(.{
            .operation = .open_frozen,
            .frozen = binding,
            .schema_version = schema_version,
            .connection = self.connection,
            .lease_ms = lease,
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
        var parsed = try record_reader.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        self.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        try self.checkDelivery(self.deadline_ns, opts.cancellation);
        return self.pages.bind(self, &.{ .next = next, .close = close }, null, null);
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
        const Read = @import("antfly_local_sources").storage_statement_read_fence.RankedRead;
        const Owner = @import("retained_read_owner.zig").Owner;
        const Stats = @FieldType(types.SearchRequest, "distributed_text_stats");
        pub const Mode = Owner.RankedMode;
        pub const Component = struct { field: ?[]const u8, stats: Stats };
        client: *Client,
        proof: sc.Proof,
        pinned: bool = false,
        mode: Mode = .fenced,
        scope_pending: bool = false,
        graph_keys_started: bool = false,
        unit_offset: usize = 0,
        reserved: bool = false,
        cancelled: ?@import("antfly_cancellation").CancellationToken = null,

        pub fn deinit(self: *@This()) void {
            self.deinitWithGraph(null);
        }

        /// The coordinator has allotted one slice of its cleanup budget
        /// to this owner. Both immutable leases must share that deadline,
        /// even when the graph transport is unresponsive.
        pub fn deinitWithGraph(self: *@This(), graph: ?RetainedSnapshot) void {
            const cancellation = self.cancelled;
            const end = time.monotonicNs() +| @as(u64, self.client.cleanup_timeout_ms) * std.time.ns_per_ms;
            var cleanup = SnapshotCleanup{};
            cleanup.enqueue(self.client);
            if (graph) |child| cleanup.collect(&.{child});
            self.* = undefined;
            cleanup.finishLeases(end, cancellation);
        }

        fn invoke(self: *@This(), a: std.mem.Allocator, request: rpc.Request) !http.HttpResponse {
            return self.invokeWithDispatch(a, request, null);
        }

        fn invokeWithDispatch(self: *@This(), a: std.mem.Allocator, request: rpc.Request, dispatched: ?*bool) !http.HttpResponse {
            if (self.cancelled) |token| try token.check();
            var response = try self.client.callUntil(a, request, self.cancelled, self.client.rpcDeadline(request), dispatched);
            errdefer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            if (time.monotonicNs() >= self.client.rpcDeadline(request)) return error.DeadlineExceeded;
            return response;
        }

        pub fn prepare(a: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema: u32, body: []const u8, deadline: ?u64, admission_deadline_ns: ?u64, cancellation: ?@import("antfly_cancellation").CancellationToken, mode: Mode, statement_id: u128) !@This() {
            const client = try Client.create(a, executor, base_uri, table, route, schema, deadline);
            errdefer client.destroy();
            // Only a dispatched prepare can leave an unknown lease on the owner.
            var dispatched = false;
            errdefer if (dispatched) client.cancelUnknown();
            client.telemetry_statement_id = statement_id;
            client.ranked_admission_deadline_ns = admission_deadline_ns;
            var value = @This(){ .client = client, .mode = mode, .scope_pending = mode == .scoped, .cancelled = cancellation, .proof = .{ .table_id = route.table_id, .group_id = route.route.group_id, .topology_epoch = route.topology_epoch, .schema_version = schema, .read_revision = 0, .target_revision = 0, .identity_generation = 0 } };
            const ttl = @min(rpc.max_lease_ms, @max(1, (client.deadline_ns -| time.monotonicNs()) / std.time.ns_per_ms));
            var response = try value.invokeWithDispatch(a, .{ .operation = .ranked_prepare, .ranked_v1 = mode, .schema_version = schema, .connection = client.connection, .lease_ms = @intCast(ttl), .ranked_body = body }, &dispatched);
            defer response.deinit(a);
            var parsed = try record_reader.parseFromSlice(rpc.Response, a, response.body, .{});
            defer parsed.deinit();
            try value.checkReply(&parsed.value, .prepare);
            client.token = parsed.value.token.?;
            return value;
        }

        fn checkReply(self: *const @This(), reply: *const rpc.Response, step: enum { prepare, pin, bind }) !void {
            if (reply.busy or reply.sequence != 0 or reply.ranked_v1 != self.mode or
                (reply.token != null) != (step == .prepare) or
                (reply.ranked_revision != null) != (step == .pin)) return error.InvalidRetainedReadResponse;
        }

        pub fn pin(self: *@This(), fence: reads.StatementReadFence) !void {
            if (self.pinned or self.mode == .published or fence.vtable.validate != &Client.validate) return error.RetainedReadSequenceMismatch;
            const short: *Client = @ptrCast(@alignCast(fence.ptr));
            const c = self.client;
            if (!std.mem.eql(u8, c.uri, short.uri) or !std.mem.eql(u8, c.route, short.route) or c.schema_version != short.schema_version) return error.RetainedReadScopeChanged;
            try self.requestPin(.{ .operation = .ranked_pin, .ranked_v1 = self.mode, .schema_version = c.schema_version, .token = c.token, .ranked_capture = short.token });
        }

        pub fn pinPublished(self: *@This()) !void {
            if (self.pinned or self.mode != .published) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var request = rpc.Request{ .operation = .ranked_pin, .ranked_v1 = self.mode, .schema_version = c.schema_version, .token = c.token, .connection = c.connection };
            const remaining = c.rpcDeadline(request) -| time.monotonicNs();
            if (remaining == 0) return error.DeadlineExceeded;
            request.lease_ms = @intCast(@min(5000, @max(1, remaining / std.time.ns_per_ms)));
            try self.requestPin(request);
        }

        fn requestPin(self: *@This(), request: rpc.Request) !void {
            const c = self.client;
            errdefer c.poisoned.store(true, .release);
            var response = try self.invoke(c.alloc, request);
            defer response.deinit(c.alloc);
            var parsed = try record_reader.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            try self.checkReply(&parsed.value, .pin);
            const revision = parsed.value.ranked_revision.?;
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
            if (self.graph_keys_started) return error.RetainedReadSequenceMismatch;
            if (!self.reserved) return false;
            const c = self.client;
            var response = try self.invoke(c.alloc, .{ .operation = .ranked_align, .schema_version = c.schema_version, .token = c.token });
            defer response.deinit(c.alloc);
            var parsed = try record_reader.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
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
            var parsed = try record_reader.parseFromSlice(?sc.Placement, c.alloc, response.body, .{});
            defer parsed.deinit();
            return parsed.value;
        }

        pub fn validateCurrent(self: *@This()) !void {
            if (!self.pinned) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(c.alloc, .{ .operation = .ranked_validate, .schema_version = c.schema_version, .token = c.token });
            defer response.deinit(c.alloc);
            var parsed = try record_reader.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            if (parsed.value.busy or parsed.value.token != null) return error.InvalidRetainedReadResponse;
        }

        pub fn authorizeGraphKeys(self: *@This(), a: std.mem.Allocator, keys: []const []const u8) ![]bool {
            if (!self.pinned or !self.scope_pending) return error.RetainedReadSequenceMismatch;
            try @import("retained_read_owner.zig").Owner.validateGraphKeys(keys);
            const c = self.client;
            self.graph_keys_started = true;
            errdefer c.poisoned.store(true, .release);
            var response = try self.invoke(a, .{ .operation = .ranked_graph_keys, .schema_version = c.schema_version, .token = c.token, .connection = c.connection, .ranked_graph_keys = keys });
            defer response.deinit(a);
            // Bound parsing independently of the large ranked page allowance.
            if (response.body.len > 4096) return error.InvalidRetainedReadResponse;
            var parsed = record_reader.parseFromSlice(rpc.GraphDecisions, a, response.body, .{}) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidRetainedReadResponse,
            };
            defer parsed.deinit();
            if (!std.meta.eql(c.token, parsed.value.token) or parsed.value.allowed.len != keys.len)
                return error.InvalidRetainedReadResponse;
            return a.dupe(bool, parsed.value.allowed);
        }

        pub fn bindScope(self: *@This(), req: types.SearchRequest) !void {
            if (!self.pinned or !self.scope_pending) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            // A lost reply may already have consumed the reservation.
            errdefer c.poisoned.store(true, .release);
            var response = try self.invoke(c.alloc, .{
                .operation = .ranked_bind_scope,
                .schema_version = c.schema_version,
                .token = c.token,
                .ranked_scope = .{
                    .filter_query_json = req.filter_query_json,
                    .exclusion_query_json = req.exclusion_query_json,
                    .doc_filter_bindings = req.doc_filter_bindings,
                    .list_filters = req.list_filters,
                },
            });
            defer response.deinit(c.alloc);
            var parsed = try record_reader.parseFromSlice(rpc.Response, c.alloc, response.body, .{});
            defer parsed.deinit();
            try self.checkReply(&parsed.value, .bind);
            self.scope_pending = false;
        }

        pub fn component(self: *@This(), a: std.mem.Allocator, i: usize) !std.json.Parsed(Component) {
            if (!self.pinned or self.scope_pending) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_stats, .schema_version = c.schema_version, .token = c.token, .ranked_component = i });
            defer response.deinit(a);
            return record_reader.parseFromSlice(Component, a, response.body, .{ .allocate = .alloc_always });
        }

        pub fn temporalReduce(self: *@This(), a: std.mem.Allocator, shards: ?[]const u8) ![]u8 {
            if (!self.pinned or self.scope_pending) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_temporal, .schema_version = c.schema_version, .token = c.token, .temporal_shards = shards });
            defer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            return a.dupe(u8, response.body);
        }
        pub fn backgroundCounts(self: *@This(), a: std.mem.Allocator, candidates: ?[]const u8) ![]u8 {
            if (!self.pinned or self.scope_pending) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_background, .schema_version = c.schema_version, .token = c.token, .ranked_body = candidates });
            defer response.deinit(a);
            if (self.cancelled) |token| try token.check();
            return a.dupe(u8, response.body);
        }
        pub fn units(self: *@This(), a: std.mem.Allocator, lists: []const Stats, selected: []const types.SearchHit, expand: bool) ![]Read.UnitEvidence {
            if (!self.pinned or self.scope_pending or lists.len > 1) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            const keys = try Read.unitKeys(a, selected);
            defer a.free(keys);
            const batch = Owner.UnitBatch{ .offset = self.unit_offset, .expand = expand, .keys = keys };
            errdefer c.poisoned.store(true, .release);
            var response = try self.invoke(a, .{ .operation = .ranked_search, .schema_version = c.schema_version, .token = c.token, .connection = c.connection, .ranked_lists = lists, .ranked_units = batch });
            defer response.deinit(a);
            var budget: @import("antfly_local_sources").sql_memory_budget = .{ .backing = a, .limit = rpc.max_response_bytes };
            const parsed = record_reader.parseFromSlice(Owner.UnitReply, budget.allocator(), response.body, .{}) catch |err| {
                if (budget.exhausted) return error.RetainedReadPageTooLarge;
                if (err == error.OutOfMemory) return err;
                return error.InvalidRetainedReadResponse;
            };
            defer parsed.deinit();
            const reply = parsed.value;
            if (!std.meta.eql(c.token, reply.token) or reply.read_revision != self.proof.read_revision or reply.target_revision != self.proof.target_revision or
                reply.batch.offset != batch.offset or reply.batch.expand != expand or reply.batch.keys.len != keys.len or reply.rows.len != keys.len)
                return error.InvalidRetainedReadResponse;
            const rows = try a.alloc(Read.UnitEvidence, keys.len);
            @memset(rows, .{ .hydrated = false, .stored_data = null, .chunk_hits = &.{} });
            errdefer Read.freeUnits(a, rows);
            var remaining: usize = if (expand) types.max_canonical_hierarchy_total_matches else 0;
            for (keys, reply.batch.keys, selected, reply.rows, rows) |key, echoed, hit, row, *out| {
                if (self.cancelled) |token| try token.check();
                if (!std.mem.eql(u8, key.id, echoed.id) or !std.mem.eql(u8, key.envelope, echoed.envelope) or
                    (!row.hydrated and row.stored_data != null) or row.chunk_hits.len > @min(remaining, types.max_canonical_hierarchy_matches_per_group))
                    return error.InvalidRetainedReadResponse;
                remaining -= row.chunk_hits.len;
                out.hydrated = row.hydrated;
                if (row.stored_data) |bytes| out.stored_data = try a.dupe(u8, bytes);
                const chunks = try a.alloc(types.ChunkHit, row.chunk_hits.len);
                var used: usize = 0;
                errdefer {
                    for (chunks[0..used]) |*chunk| chunk.deinit(a);
                    a.free(chunks);
                }
                for (chunks, row.chunk_hits) |*chunk, src| {
                    const ref = src.artifact_ref orelse return error.InvalidRetainedReadResponse;
                    const unit = hit.artifact_ref.?;
                    if (ref.kind != .chunk or !std.mem.eql(u8, ref.document_id, unit.document_id)) return error.InvalidRetainedReadResponse;
                    // The owner also verifies payload-bound units via _parent_unit_key.
                    // An explicit unit in the chunk key must agree with the winner.
                    if (ref.unit_id) |id| {
                        if (!std.mem.eql(u8, id, unit.unit_id.?)) return error.InvalidRetainedReadResponse;
                    }
                    const canonical = @import("antfly_local_sources").storage_db_artifact_ids.artifactPublicIdAlloc(a, ref) catch |err| {
                        if (err == error.OutOfMemory) return err;
                        return error.InvalidRetainedReadResponse;
                    };
                    defer a.free(canonical);
                    if (!std.mem.eql(u8, canonical, src.id)) return error.InvalidRetainedReadResponse;
                    chunk.* = try src.clone(a);
                    used += 1;
                }
                out.chunk_hits = chunks;
            }
            if (self.cancelled) |token| try token.check();
            if (time.monotonicNs() >= c.deadline_ns) return error.DeadlineExceeded;
            self.unit_offset += keys.len;
            return rows;
        }

        pub fn search(self: *@This(), a: std.mem.Allocator, lists: []const Stats) !types.SearchResult {
            if (!self.pinned or self.scope_pending) return error.RetainedReadSequenceMismatch;
            const c = self.client;
            var response = try self.invoke(a, .{ .operation = .ranked_search, .schema_version = c.schema_version, .token = c.token, .ranked_lists = lists });
            defer response.deinit(a);
            var result = try @import("antfly_local_sources").api_local_query_contract.parsePinnedSearchResult(a, response.body, self.proof.read_revision, self.proof.target_revision);
            errdefer result.deinit();
            if (self.cancelled) |token| try token.check();
            return result;
        }
    };

    const fence_vtable: reads.StatementReadFence.VTable = .{ .validate = validate, .open = open, .capture_snapshot = captureSnapshot, .capture_snapshot_with_indexes = captureSnapshotWithIndexes, .capture_graph = captureGraph, .release = close };

    fn localFence(ptr: *anyopaque) reads.StatementReadFence {
        return .{ .graph_finalizes_validation = true, .ptr = ptr, .vtable = &fence_vtable };
    }

    fn remoteFence(fence: reads.StatementReadFence) ?*Client {
        if (fence.vtable != &fence_vtable or fence.boundary_dispatch != localFence(fence.ptr).boundary_dispatch)
            return null;
        return @ptrCast(@alignCast(fence.ptr));
    }

    pub fn fenceCleanupTimeout(fence: reads.StatementReadFence) *u32 {
        const client = remoteFence(fence) orelse unreachable;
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

    const CaptureDeadlines = struct {
        execution_ns: ?u64,
        sql_admission_ns: ?u64 = null,
    };

    pub fn capture(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !?reads.StatementReadFence {
        return captureInPhase(alloc, executor, base_uri, table, route, schema_version, .{ .execution_ns = deadline_ns }, false, .ordinary, 0);
    }

    /// Only for an unpublished SQL snapshot cohort. A previously retained
    /// snapshot must never be reopened on a different voter.
    pub fn captureSnapshotAdmission(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64) !?reads.StatementReadFence {
        if (route.admission_deadline_io != null) return error.InvalidRetainedReadQuery;
        return captureSqlAdmission(alloc, executor, base_uri, table, route, schema_version, .{ .execution_ns = deadline_ns, .sql_admission_ns = route.admission_deadline_ns });
    }

    /// Statement routes carry the coordinator's short admission deadline in
    /// platform time. Only an independently issued cursor gets the longer lease.
    pub fn captureStatement(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, execution_ns: u64) !?reads.StatementReadFence {
        if (route.admission_deadline_io != null) return error.InvalidRetainedReadQuery;
        const admission_ns = route.admission_deadline_ns orelse return error.InvalidRetainedReadQuery;
        return captureSqlAdmission(alloc, executor, base_uri, table, route, schema_version, .{ .execution_ns = execution_ns, .sql_admission_ns = admission_ns });
    }

    fn captureSqlAdmission(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadlines: CaptureDeadlines) !?reads.StatementReadFence {
        var admission: SqlAdmission = .{};
        return captureInPhase(alloc, executor, base_uri, table, route, schema_version, deadlines, false, .{ .sql_admission = &admission }, 0) catch |err| return admission.failure(route, err);
    }

    // A transport error with the same name is not evidence that the owner
    // declined admission. Keep the evidence local to one call so no issued
    // fence, cursor or cleanup RPC inherits permission to rediscover a voter.
    const SqlAdmission = struct {
        rejection_deadline_ns: ?u64 = null,

        fn failure(self: SqlAdmission, route: metadata.CatalogRouteFence, err: anyerror) anyerror {
            if (err != error.NotLeader and err != error.StorageReadTemporarilyUnavailable) return err;
            const deadline = self.rejection_deadline_ns orelse return error.RetainedReadRestartRequired;
            if (route.route.execution != .replicated) return error.RetainedReadRestartRequired;
            // Scoped connection cleanup can itself consume the remaining
            // admission budget or overlap a cancellation.
            route.admission_cancellation.check() catch |reason| return switch (reason) {
                error.NotLeader, error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.SqlStatementReadUnavailable => error.RetainedReadRestartRequired,
                else => reason,
            };
            if (time.monotonicNs() >= deadline) return error.DeadlineExceeded;
            // While the replacement owner is catching up it can decline
            // the first capture without ever issuing a token. Let SQL
            // release all sibling fences and retry under its original
            // budget. Only NotLeader should exclude this voter.
            return if (err == error.StorageReadTemporarilyUnavailable) error.ReadUnavailable else error.NotLeader;
        }
    };

    pub fn captureFor(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64, ranked_only: bool) !?reads.StatementReadFence {
        return captureRankedTraced(alloc, executor, base_uri, table, route, schema_version, deadline_ns, ranked_only, 0);
    }

    pub fn captureRankedTraced(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadline_ns: ?u64, ranked_only: bool, statement_id: u128) !?reads.StatementReadFence {
        return captureInPhase(alloc, executor, base_uri, table, route, schema_version, .{ .execution_ns = deadline_ns }, ranked_only, .ranked_admission, statement_id);
    }

    fn captureInPhase(alloc: std.mem.Allocator, executor: http.RequestExecutor, base_uri: []const u8, table: []const u8, route: metadata.CatalogRouteFence, schema_version: u32, deadlines: CaptureDeadlines, ranked_only: bool, phase: CallPhase, statement_id: u128) !?reads.StatementReadFence {
        const self = try create(alloc, executor, base_uri, table, route, schema_version, deadlines.execution_ns);
        errdefer self.destroy();
        var dispatched = false;
        errdefer if (dispatched) self.cancelUnknown();
        self.telemetry_statement_id = statement_id;
        self.sql_admission_deadline_ns = deadlines.sql_admission_ns;
        self.fence_cancellation = route.admission_cancellation;
        try self.fence_cancellation.check();
        // A lost reply can also lose cancellation. Limit the owner's
        // orphaned apply fence to the remaining admission budget.
        const remaining = self.sqlAdmissionDeadline() -| time.monotonicNs();
        if (remaining == 0) return error.DeadlineExceeded;
        const lease_ms = @min(5000, @max(1, remaining / std.time.ns_per_ms));
        // A ranked statement can need a full primary fence during
        // activation, graph evaluation or exact fallback. Its wire opcode
        // alone does not distinguish admission from an ordinary cursor.
        const request: rpc.Request = .{ .operation = if (ranked_only and route.statement_timeline != null) .ranked_fence else .capture, .schema_version = schema_version, .lease_ms = @intCast(lease_ms), .connection = self.connection };
        var response = try self.callInPhase(self.alloc, request, self.fence_cancellation, self.rpcDeadline(request), &dispatched, phase);
        defer response.deinit(alloc);
        var parsed = try record_reader.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        if (parsed.value.sequence != 0 or parsed.value.ranked_v1 != null) return error.InvalidRetainedReadResponse;
        try self.checkDelivery(self.sqlAdmissionDeadline(), self.fence_cancellation);
        if (parsed.value.busy and parsed.value.token == null) {
            self.destroy();
            return null;
        }
        self.token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        return localFence(self);
    }
    // Bound even a lost cursor open by the remaining scan budget. Only
    // reusable snapshot retention is independent of its creating request.
    fn executionLeaseMs(deadline: u64, maximum_ms: u32) !u32 {
        const remaining = deadline -| time.monotonicNs();
        if (remaining == 0) return error.DeadlineExceeded;
        return @intCast(@min(maximum_ms, 1 + (remaining - 1) / std.time.ns_per_ms));
    }

    // A successful transport or decoder can finish after cancellation or
    // deadline. Check at handoff, while any new capability or page still
    // has an error cleanup and without storing a request token on a fork.
    fn checkDelivery(self: *const Client, deadline: u64, cancellation: ?@import("antfly_cancellation").CancellationToken) !void {
        if (cancellation) |token| try token.check();
        if (self.poisoned.load(.acquire)) return error.RetainedReadRestartRequired;
        if (time.monotonicNs() >= deadline) return error.DeadlineExceeded;
    }

    fn call(self: *Client, request: rpc.Request) !http.HttpResponse {
        return self.callAllocWithCancellation(self.alloc, request, null);
    }
    fn callWithCancellation(self: *Client, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken) !http.HttpResponse {
        return self.callAllocWithCancellation(self.alloc, request, token);
    }
    fn sqlAdmissionDeadline(self: *const Client) u64 {
        return @min(self.deadline_ns, self.sql_admission_deadline_ns orelse self.deadline_ns);
    }

    // Admission polls share a single time budget. Ranking, hydration and
    // the owner's retained lease still have the caller's execution deadline.
    fn rpcDeadline(self: *const Client, request: rpc.Request) u64 {
        return switch (request.operation) {
            .capture, .open, .snapshot, .validate, .range_proofs => self.sqlAdmissionDeadline(),
            .ranked_prepare, .ranked_pin, .ranked_align, .ranked_placement => @min(self.deadline_ns, self.ranked_admission_deadline_ns orelse self.deadline_ns),
            else => self.deadline_ns,
        };
    }

    fn callAllocWithCancellation(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken) !http.HttpResponse {
        return self.callUntil(a, request, token, self.rpcDeadline(request), null);
    }

    fn callUntil(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken, deadline: u64, dispatched: ?*bool) !http.HttpResponse {
        return self.callInPhase(a, request, token, deadline, dispatched, .ordinary);
    }

    const CallPhase = union(enum) { ordinary, ranked_admission, sql_admission: *SqlAdmission };

    fn callInPhase(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken, deadline: u64, dispatched: ?*bool, phase: CallPhase) !http.HttpResponse {
        // Includes local encoding and acknowledgement validation. The
        // owner reports its own CPU only if the request reaches it.
        var span = @import("antfly_local_sources").api_query_contract.operation_trace.Span.begin(.retained_rpc_client);
        span.statement_id = self.telemetry_statement_id;
        span.shard = self.group_id;
        defer span.finish(null);
        return self.executeInPhase(a, request, token, deadline, dispatched, phase) catch |failure| {
            span.failure = failure;
            return failure;
        };
    }

    fn executeInPhase(self: *Client, a: std.mem.Allocator, request: rpc.Request, token: ?@import("antfly_cancellation").CancellationToken, deadline: u64, dispatched: ?*bool, phase: CallPhase) !http.HttpResponse {
        var cancellation: ?http.RequestCancellation = if (token) |value| http.RequestCancellation.fromToken(value) else null;
        const cleanup = request.operation == .close or request.operation == .cancel;
        if (self.poisoned.load(.acquire) and !cleanup) return error.RetainedReadRestartRequired;
        const now = time.monotonicNs();
        if (now >= deadline and !cleanup) return error.DeadlineExceeded;
        const timeout: u32 = if (cleanup) self.cleanup_timeout_ms else @intCast(@max(1, @min(5000, (deadline -| now) / std.time.ns_per_ms)));
        const body = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(body);
        if (body.len > rpc.max_request_bytes) return error.InvalidRetainedReadQuery;
        var timeout_buffer: [16]u8 = undefined;
        var header_storage: [6]http.RequestHeader = undefined;
        header_storage[0..3].* = .{
            .{ .name = "accept", .value = @import("retained_read_page.zig").media_type },
            .{ .name = metadata.catalog_route_fence_header, .value = self.route },
            .{ .name = metadata.catalog_route_deadline_ms_header, .value = try std.fmt.bufPrint(&timeout_buffer, "{d}", .{timeout}) },
        };
        var header_count: usize = 3;
        // Correlation only. Never include credentials, handles or route
        // claims in the diagnostic context or use it to select a reader.
        var diagnostic: [39]u8 = undefined;
        if (self.telemetry_statement_id != 0) {
            header_storage[header_count] = .{ .name = "x-antfly-statement-id", .value = try std.fmt.bufPrint(&diagnostic, "{d}", .{self.telemetry_statement_id}) };
            header_count += 1;
        }
        const authority = @import("antfly_local_sources").common_relation_owner_authority;
        const owned_grant = if (self.native_descriptor) |descriptor| grant: {
            if (descriptor.kind != .temporary) break :grant null;
            const minter = self.owner_minter orelse return error.SqlTemporaryRelationNotOwned;
            try descriptor.requireConnectionOwner(minter.owner);
            break :grant try minter.mint(a, .{ .purpose = .read, .table_id = self.table_id, .group_id = self.group_id, .descriptor_fingerprint = try descriptor.fingerprint(), .body_digest = authority.bodyDigest(body) });
        } else null;
        defer if (owned_grant) |value| a.free(value);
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
        // Never resend this RPC. A local scheduler can prove it refused
        // admission before dispatch. Only then may the statement coordinator
        // reacquire its unpublished cohort within the original budget.
        var delivery: http.RequestDeliveryTracker = .{};
        if (dispatched) |sent| sent.* = true;
        var response = self.executor.execute(a, .{ .method = .POST, .uri = self.uri, .headers = header_storage[0..header_count], .content_type = "application/json", .body = body, .timeout_ms = timeout, .cancellation = if (cancellation) |*value| value else null, .max_response_bytes = rpc.max_response_bytes, .delivery_tracker = &delivery }) catch |err| {
            self.poisoned.store(true, .release);
            if (delivery.load() == .not_sent) {
                if (dispatched) |sent| sent.* = false;
                // Only a refused connection before sending a ranked admission
                // request can invalidate this endpoint hint. A lost reply,
                // an issued fence or a cursor is never replayed here.
                if (err == error.ConnectionRefused) switch (request.operation) {
                    .admit, .capture => if (phase == .ranked_admission) return error.RankedOwnerNotContacted,
                    .ranked_prepare, .ranked_fence => return error.RankedOwnerNotContacted,
                    else => {},
                };
                if (err == error.ConcurrencyUnavailable) switch (request.operation) {
                    .admit, .ranked_prepare, .ranked_fence, .ranked_pin => return error.Backpressured,
                    else => {},
                };
            }
            // A transport failure cannot stand in for an explicit SQL
            // admission rejection, even if the error names coincide.
            if (phase == .sql_admission and (err == error.ReadUnavailable or err == error.SqlStatementReadUnavailable))
                return error.RetainedReadRestartRequired;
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
            const acknowledged = std.mem.eql(u8, response.header(metadata.catalog_route_fence_ack_header) orelse "", metadata.catalog_route_fence_ack_value);
            // A stale route invalidates the entire admission attempt. The
            // caller must unwind every owner and resolve a new topology.
            // Only the pre-execution fence check may restart validation.
            // Evaluation, delivery and retained cursors stay terminal.
            // A displaced published owner cannot become current by pinning the
            // same prepared handle again. Only an acknowledged pre-capture
            // rejection can redirect admission. Never replay an ambiguous RPC.
            if (response.status == 503 and acknowledged and std.mem.eql(u8, response.body, "PublishedOwnerDisplaced") and
                rpc.requestsPublishedProof(request)) return error.PublishedOwnerDisplaced;
            if (phase == .sql_admission and (request.operation == .admit or request.operation == .capture) and
                request.token == null and response.status == 503 and acknowledged)
            {
                inline for (.{ error.NotLeader, error.StorageReadTemporarilyUnavailable }) |failure| {
                    if (std.mem.eql(u8, response.body, @errorName(failure))) {
                        phase.sql_admission.rejection_deadline_ns = deadline;
                        return failure;
                    }
                }
            }
            if (response.status == 503 and acknowledged and std.mem.eql(u8, response.body, "TopologyChanged")) {
                switch (request.operation) {
                    .capture, .validate => if (phase == .ranked_admission) return error.TopologyChanged,
                    .admit, .ranked_prepare, .ranked_fence, .ranked_pin => return error.TopologyChanged,
                    else => {},
                }
            }
            if (unpublishedAdmissionError(request.operation, response.status, acknowledged, response.body)) |err| return err;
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

    /// Called only while all acquisition fences are still held.
    pub fn validateRankedAdmission(fence: reads.StatementReadFence) !void {
        if (fence.vtable.validate != &Client.validate) return fence.validate();
        const self: *Client = @ptrCast(@alignCast(fence.ptr));
        const request: rpc.Request = .{ .operation = .validate, .schema_version = self.schema_version, .token = self.token };
        var response = try self.callInPhase(self.alloc, request, self.fence_cancellation, self.rpcDeadline(request), null, .ranked_admission);
        defer response.deinit(self.alloc);
        try self.checkDelivery(self.deadline_ns, self.fence_cancellation);
    }

    pub fn validate(ptr: *anyopaque) !void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.callAllocWithCancellation(self.alloc, .{ .operation = .validate, .schema_version = self.schema_version, .token = self.token }, self.fence_cancellation);
        defer response.deinit(self.alloc);
        try self.checkDelivery(self.sqlAdmissionDeadline(), self.fence_cancellation);
    }

    /// Explicit heartbeat for a transaction-owned snapshot. This never opens
    /// a replacement cut. As with other retained operations, ambiguous delivery
    /// poisons the client; recovery must not silently recapture newer data.
    pub fn renewSnapshot(self: *Client, lease_ms: u32) !void {
        try self.renewUntil(lease_ms, self.deadline_ns, null);
        try self.checkDelivery(self.deadline_ns, null);
    }

    fn renewUntil(self: *Client, lease_ms: u32, deadline: u64, cancellation: ?@import("antfly_cancellation").CancellationToken) !void {
        if (lease_ms == 0 or lease_ms > rpc.max_lease_ms) return error.InvalidRetainedReadLease;
        var response = try self.callUntil(self.alloc, .{ .operation = .renew_snapshot, .schema_version = self.schema_version, .token = self.token, .connection = self.connection, .lease_ms = lease_ms }, cancellation, deadline, null);
        defer response.deinit(self.alloc);
        if (self.poisoned.load(.acquire)) return error.RetainedReadRestartRequired;
        // Resource retention is not execution admission. Heartbeats must never
        // extend the caller's statement deadline or bypass its cancellation.
    }

    fn captureSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
        return captureSnapshotWithIndexes(ptr, alloc, .{});
    }
    fn captureSnapshotWithIndexes(ptr: *anyopaque, alloc: std.mem.Allocator, indexes: types.StatementIndexes) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
        const self: *Client = @ptrCast(@alignCast(ptr));
        const fork = try self.acquireChild(alloc, .{ .operation = .snapshot, .schema_version = self.schema_version, .graph_indexes = indexes.graphs, .text_index = indexes.text }, self.deadline_ns, self.fence_cancellation);
        return localSnapshot(fork.client);
    }

    const Child = struct {
        client: *Client,
        text_filter_digest: ?[32]u8,
        required_indexes_digest: ?[32]u8,
    };

    // Until handoff, cancel only the fork's connection if its token is
    // unknown. A verified token needs just a close, even on cancellation.
    fn acquireChild(self: *Client, alloc: std.mem.Allocator, input: rpc.Request, execution_ns: u64, cancellation: ?@import("antfly_cancellation").CancellationToken) !Child {
        // A cursor or snapshot must be issued while the capture is live.
        // Retained children keep their own execution and renewal budgets.
        const deadline = switch (input.operation) {
            .open, .snapshot => @min(execution_ns, self.rpcDeadline(input)),
            else => execution_ns,
        };
        try self.checkDelivery(deadline, cancellation);
        const child = try alloc.create(Client);
        errdefer alloc.destroy(child);
        const uri = try alloc.dupe(u8, self.uri);
        errdefer alloc.free(uri);
        const route = try alloc.dupe(u8, self.route);
        errdefer alloc.free(route);
        var request = input;
        request.token = self.token;
        request.connection = try newConnection(self.executor);
        if (request.connection == self.connection) return error.ReadUnavailable;
        request.lease_ms = if (request.operation == .snapshot) rpc.max_lease_ms else try executionLeaseMs(execution_ns, rpc.max_lease_ms);
        try self.checkDelivery(deadline, cancellation);
        var dispatched = false;
        var opened: ?registry.Token = null;
        errdefer if (opened) |handle| {
            self.releaseRemote(.{ .operation = .close, .schema_version = self.schema_version, .token = handle });
        } else if (dispatched) self.cancelConnection(request.connection);
        var response = try self.callUntil(self.alloc, request, cancellation, deadline, &dispatched);
        defer response.deinit(self.alloc);
        var parsed = try record_reader.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        const token = parsed.value.token orelse return error.InvalidRetainedReadResponse;
        // The same owner registry issues a new sequence for every insert.
        // Never close an echoed parent or another stale capability.
        if (token.incarnation != self.token.incarnation or token.sequence <= self.token.sequence) return error.InvalidRetainedReadResponse;
        opened = token;
        try self.checkDelivery(deadline, cancellation);
        if (request.query) |query| {
            if (query.text_filter) |text| {
                const expected = text.digest();
                if (parsed.value.text_filter_digest == null or !std.mem.eql(u8, &expected, &parsed.value.text_filter_digest.?)) return error.UnsupportedSqlExecution;
            } else if (query.tenant_vector) |vector| {
                if (!std.meta.eql(parsed.value.text_filter_digest, @as(?[32]u8, vector.digest()))) return error.UnsupportedSqlExecution;
            } else if (parsed.value.text_filter_digest != null) return error.InvalidRetainedReadResponse;
            try types.sql_view_index_requirements.requireDigest(request.required_sql_indexes, parsed.value.required_indexes_digest);
            try self.checkDelivery(deadline, cancellation);
        }
        // A reusable fork never owns its originating request's signal.
        child.* = .{ .alloc = alloc, .executor = self.executor, .uri = uri, .route = route, .schema_version = self.schema_version, .deadline_ns = execution_ns, .token = token, .connection = request.connection, .native_descriptor = self.native_descriptor, .owner_minter = self.owner_minter, .table_id = self.table_id, .group_id = self.group_id };
        if (input.operation == .open) child.sql_admission_deadline_ns = self.sql_admission_deadline_ns;
        return .{ .client = child, .text_filter_digest = parsed.value.text_filter_digest, .required_indexes_digest = parsed.value.required_indexes_digest };
    }

    const RetainedSnapshot = @import("antfly_local_sources").storage_statement_read_fence.Snapshot;
    const snapshot_vtable: RetainedSnapshot.VTable = .{ .renew = renewRetainedSnapshot, .open = openSnapshot, .graph_page = graphPage, .release = close };
    const cursor_methods: reads.RelationalReadView.Controlled.Methods = .{ .next = next, .close = close, .normalize = normalize, .range_proofs = rangeProofs };

    fn localSnapshot(ptr: *anyopaque) RetainedSnapshot {
        return .{ .ptr = ptr, .vtable = &snapshot_vtable };
    }

    fn remoteSnapshot(snapshot: RetainedSnapshot) ?*Client {
        if (snapshot.vtable != &snapshot_vtable or snapshot.boundary_dispatch != localSnapshot(snapshot.ptr).boundary_dispatch)
            return null;
        return @ptrCast(@alignCast(snapshot.ptr));
    }

    /// Transferring the client is safe only after the final borrow has
    /// ended. Drain local readers before any transport, even for a partial
    /// last relation. All child clients share one cleanup deadline.
    pub const SnapshotCleanup = struct {
        const Set = @import("../storage/relational_read_set.zig").Set;
        pub const max_owners = Set.max_owners;
        // Link the clients after the last borrow. Unwind cannot allocate,
        // even for multiple cursors per owner across several relations.
        head: ?*Client = null,
        fence_head: ?*Client = null,
        count: usize = 0,

        fn enqueue(self: *@This(), client: *Client) void {
            client.cleanup_next = self.head;
            self.head = client;
            self.count += 1;
        }

        pub fn combine(alloc: std.mem.Allocator, views: []const reads.RelationalReadView, primary_order: bool) !reads.RelationalReadView {
            return combineWithBudget(alloc, views, primary_order, .{});
        }

        pub fn combineWithBudget(alloc: std.mem.Allocator, views: []const reads.RelationalReadView, primary_order: bool, budget: @import("antfly_local_sources").api_routing_budget.RouteBudget) !reads.RelationalReadView {
            return Set.createWithCleanup(@This(), alloc, views, primary_order, budget);
        }

        pub fn releaseViews(views: []const reads.RelationalReadView) void {
            var cleanup = @This(){};
            cleanup.collectViews(views);
            cleanup.finish();
        }

        pub fn collect(self: *@This(), snapshots: []const RetainedSnapshot) void {
            for (snapshots) |snapshot| {
                if (remoteSnapshot(snapshot)) |client| {
                    self.enqueue(client);
                } else snapshot.deinit();
            }
        }

        // Failed opens can own an arbitrary prefix of the same cohort.
        // Never reinterpret a cursor from another ABI implementation.
        pub fn collectViews(self: *@This(), views: []const reads.RelationalReadView) void {
            for (views) |view| {
                if (Set.collectIfOwned(view, self)) continue;
                if (reads.RelationalReadView.Controlled.ownerFor(view, &cursor_methods)) |owner| {
                    self.enqueue(@ptrCast(@alignCast(owner)));
                } else view.deinit();
            }
        }

        pub fn collectFences(self: *@This(), fences: []const reads.StatementReadFence) void {
            for (fences) |fence| {
                if (remoteFence(fence)) |client| {
                    client.cleanup_next = self.fence_head;
                    self.fence_head = client;
                    self.count += 1;
                } else fence.deinit();
            }
        }

        pub fn finish(self: *@This()) void {
            self.finishUntil(null);
        }

        fn finishUntil(self: *@This(), deadline_ns: ?u64) void {
            self.finishLeases(deadline_ns, null);
        }

        // Fences can hold back writers. Always attempt to release those, even on
        // cancellation. Only immutable forks may fall back to server-side expiry.
        pub fn finishLeases(self: *@This(), deadline_ns: ?u64, cancellation: ?@import("antfly_cancellation").CancellationToken) void {
            var budget = @import("search_cohort.zig").Cleanup{ .remaining = self.count, .deadline_ns = deadline_ns };
            // A fence can stop apply. Give each one a chance before spending
            // any remaining allowance on immutable cursor and snapshot leases.
            while (self.fence_head) |client| {
                self.fence_head = client.cleanup_next;
                client.cleanup_timeout_ms = budget.next();
                Client.close(client);
            }
            while (self.head) |client| {
                self.head = client.cleanup_next;
                client.cleanup_timeout_ms = budget.nextLease() orelse {
                    // The owner bounds every lease even if close is lost.
                    client.destroy();
                    continue;
                };
                client.closeWithCancellation(cancellation);
            }
            self.count = 0;
        }
    };

    /// Only the local RPC adapter accepts a per-call transport token. Other
    /// storage engines keep their native ABI, deadline and renewal semantics.
    pub fn renewJoinSnapshot(snapshot: RetainedSnapshot, deadline: u64, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        try cancellation.check();
        if (time.monotonicNs() >= deadline) return error.DeadlineExceeded;
        if (remoteSnapshot(snapshot)) |self| {
            errdefer self.poisoned.store(true, .release);
            try self.renewUntil(rpc.max_lease_ms, deadline, cancellation);
        } else try snapshot.renew(deadline);
        try cancellation.check();
        if (time.monotonicNs() >= deadline) return error.DeadlineExceeded;
    }

    fn captureGraph(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("antfly_local_sources").storage_statement_read_fence.GraphInput) !@import("antfly_local_sources").storage_statement_read_fence.GraphRead {
        const self: *Client = @ptrCast(@alignCast(ptr));
        const fork = try self.acquireChild(alloc, .{ .operation = .graph_snapshot, .schema_version = self.schema_version, .graph = input }, self.deadline_ns, self.fence_cancellation);
        return .{ .ptr = fork.client, .vtable = &.{ .invoke = invokeGraph, .invoke_with_cancellation = invokeGraphWithCancellation, .release = close, .open_sql = openGraphSql } };
    }
    fn invokeGraph(ptr: *anyopaque, alloc: std.mem.Allocator, body: []const u8) ![]u8 {
        return invokeGraphWithCancellation(ptr, alloc, body, .none);
    }
    fn invokeGraphWithCancellation(ptr: *anyopaque, alloc: std.mem.Allocator, body: []const u8, signal: @import("antfly_cancellation").CancellationToken) ![]u8 {
        const self: *Client = @ptrCast(@alignCast(ptr));
        const cancellation = if (signal.ptr != null) signal else null;
        var response = self.callAllocWithCancellation(alloc, .{ .operation = .graph_invoke, .schema_version = self.schema_version, .token = self.token, .graph_body = body }, cancellation) catch |err| {
            if (@import("antfly_local_sources").api_query_response.permissionFailure(err)) return err;
            try signal.check();
            return err;
        };
        defer response.deinit(alloc);
        try self.checkDelivery(self.deadline_ns, cancellation);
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
        if (deadline_ns) |limit| if (time.monotonicNs() >= limit) return error.DeadlineExceeded;
        const deadline = deadline_ns orelse time.monotonicNs() +| 5 * std.time.ns_per_s;
        {
            errdefer self.poisoned.store(true, .release);
            try self.renewUntil(rpc.max_lease_ms, deadline, null);
        }
        // A confirmed late heartbeat ends this call. The shared snapshot
        // owner still decides whether to retire the whole transaction.
        try self.checkDelivery(deadline, null);
    }

    fn graphPage(ptr: *anyopaque, alloc: std.mem.Allocator, request: @import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Request) !@import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead.Page {
        const self: *Client = @ptrCast(@alignCast(ptr));
        try request.check();
        const deadline = request.execution_deadline_ns orelse time.monotonicNs() +| 5 * std.time.ns_per_s;
        var response = try self.callUntil(self.alloc, .{ .operation = .graph_page, .schema_version = self.schema_version, .token = self.token, .lease_ms = try executionLeaseMs(deadline, 5000), .graph_page_request = .{
            .index = request.index,
            .key = request.key,
            .edge_types = request.edge_types,
            .direction = request.direction,
            .cursor = request.cursor,
            .limits = request.limits,
        } }, request.cancellation, deadline, null);
        defer response.deinit(self.alloc);
        var parsed = try record_reader.parseFromSlice(rpc.Response, alloc, response.body, .{});
        defer parsed.deinit();
        var page = try (parsed.value.graph_page orelse return error.InvalidRetainedReadResponse).clone(alloc);
        errdefer page.deinit(alloc);
        try self.checkDelivery(deadline, request.cancellation);
        return page;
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
            parsed_query = try record_reader.parseFromSlice(types.RelationalRowQuery, alloc, opts.relational_query_json, .{ .parse_numbers = false });
            break :blk parsed_query.?.value;
        };
        // A fork borrows the statement's budget only for this RPC. Heartbeats
        // on the same snapshot cannot change it or the resulting cursor.
        const deadline = if (kind == .open_snapshot)
            opts.execution_deadline_ns orelse time.monotonicNs() +| 30 * std.time.ns_per_s
        else
            @min(self.deadline_ns, opts.execution_deadline_ns orelse self.deadline_ns);
        const fork = try self.acquireChild(alloc, .{ .operation = kind, .graph_table = table, .schema_version = self.schema_version, .from = from, .to = to, .query = query, .required_sql_indexes = opts.required_sql_indexes, .filter_query_json = opts.filter_query_json, .inclusive_from = opts.inclusive_from, .exclusive_to = opts.exclusive_to, .sql_document_preimage = opts.sql_document_preimage, .include_content_hashes = opts.include_content_hashes, .include_range_proofs = opts.include_range_proofs, .row_policy_principal_proof = opts.row_policy_principal_proof, .row_policy_database = opts.row_policy_database, .privacy_policy_version = opts.privacy_policy_version }, deadline, opts.cancellation);
        return fork.client.pages.bind(fork.client, &cursor_methods, fork.text_filter_digest, fork.required_indexes_digest);
    }

    fn next(ptr: *anyopaque, alloc: std.mem.Allocator, limit: u32, request: *const reads.RelationalReadView.RequestContext) !reads.RelationalReadView.Page {
        const self: *Client = @ptrCast(@alignCast(ptr));
        // A later Execute can narrow, never renew, this cursor's budget.
        // Borrow only during this RPC. Cleanup owns its separate deadline.
        var current = try request.platformDeadline();
        const deadline = @min(self.deadline_ns, current.deadline_ns orelse self.deadline_ns);
        current.deadline_ns = deadline;
        if (self.poisoned.load(.acquire)) return error.RetainedReadRestartRequired;
        try current.ensureDeadlineActive();
        errdefer self.poisoned.store(true, .release);
        var response = try self.callUntil(self.alloc, .{ .operation = .next, .schema_version = self.schema_version, .token = self.token, .sequence = self.sequence, .limit = limit }, current.deadlineCancellation(), deadline, null);
        defer response.deinit(self.alloc);
        try current.ensureActive();
        var page = try rpc.decodePage(alloc, response.body, self.sequence, self.schema_version, limit);
        errdefer page.deinit();
        try current.ensureActive();
        // A renewal cannot extend this Execute. A cursor deadline that
        // expired while decoding must also fence the already consumed page.
        try self.checkDelivery(@min(deadline, self.deadline_ns), null);
        self.sequence += 1;
        return page;
    }

    fn close(ptr: *anyopaque) void {
        const self: *Client = @ptrCast(@alignCast(ptr));
        self.closeWithCancellation(null);
    }

    fn closeWithCancellation(self: *Client, cancellation: ?@import("antfly_cancellation").CancellationToken) void {
        defer self.destroy();
        if (cancellation) |token| token.check() catch return;
        self.releaseRemoteWithCancellation(.{ .operation = .close, .schema_version = self.schema_version, .token = self.token }, cancellation);
    }

    fn rangeProofs(ptr: *anyopaque, alloc: std.mem.Allocator) ![]@import("antfly_local_sources").storage_range_protection.Proof {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .range_proofs, .schema_version = self.schema_version, .token = self.token });
        defer response.deinit(self.alloc);
        var parsed = try record_reader.parseFromSlice(rpc.Response, self.alloc, response.body, .{});
        defer parsed.deinit();
        const proofs = parsed.value.range_proofs;
        if (proofs.len == 0 or proofs.len > @import("antfly_local_sources").api_range_read_guards.max_proofs) return error.InvalidRetainedReadResponse;
        for (proofs, 0..) |proof, i| {
            const tracking = @import("antfly_local_sources").storage_range_protection;
            tracking.validateProof(proof) catch return error.InvalidRetainedReadResponse;
            if (i != 0 and !tracking.proofLess(proofs[i - 1], proof)) return error.InvalidRetainedReadResponse;
        }
        try self.checkDelivery(self.sqlAdmissionDeadline(), null);
        return alloc.dupe(@import("antfly_local_sources").storage_range_protection.Proof, proofs);
    }

    fn normalize(ptr: *anyopaque, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        const self: *Client = @ptrCast(@alignCast(ptr));
        var response = try self.call(.{ .operation = .normalize, .schema_version = self.schema_version, .token = self.token, .writes = writes });
        defer response.deinit(self.alloc);
        var parsed = try record_reader.parseFromSlice(rpc.Response, self.alloc, response.body, .{});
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
        try self.checkDelivery(self.deadline_ns, null);
        return result;
    }

    // A request that exhausted its arena must still be able to retire its
    // owner handles. Only cleanup may draw on this separate transport budget.
    fn releaseRemote(self: *Client, request: rpc.Request) void {
        self.releaseRemoteWithCancellation(request, null);
    }

    fn releaseRemoteWithCancellation(self: *Client, request: rpc.Request, cancellation: ?@import("antfly_cancellation").CancellationToken) void {
        std.debug.assert(request.operation == .close or request.operation == .cancel);
        var memory: @import("antfly_local_sources").sql_memory_budget = .{
            .backing = if (@import("builtin").is_test) std.testing.allocator else @import("antfly_platform").allocator.processAllocator(std.heap.smp_allocator),
            .limit = 1024 * 1024,
        };
        const a = memory.allocator();
        var response = self.callAllocWithCancellation(a, request, cancellation) catch return;
        response.deinit(a);
    }

    fn cancelUnknown(self: *Client) void {
        self.cancelConnection(self.connection);
    }

    fn cancelConnection(self: *Client, connection: u128) void {
        self.releaseRemote(.{ .operation = .cancel, .schema_version = self.schema_version, .connection = connection });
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
        test "retained read client search cohort requires exact ranked mode and reply shape" {
            for ([_]Client.Ranked.Mode{ .fenced, .published, .scoped }) |mode| {
                const ranked = Client.Ranked{ .client = undefined, .proof = undefined, .mode = mode };
                var response = rpc.Response{ .token = .{ .incarnation = 1, .sequence = 1, .slot = 0 } };
                try std.testing.expectError(error.InvalidRetainedReadResponse, ranked.checkReply(&response, .prepare));
                response.ranked_v1 = if (mode == .published) .fenced else .published;
                try std.testing.expectError(error.InvalidRetainedReadResponse, ranked.checkReply(&response, .prepare));
                response.ranked_v1 = mode;
                response.sequence = 7;
                try std.testing.expectError(error.InvalidRetainedReadResponse, ranked.checkReply(&response, .prepare));
                response.sequence = 0;
                try ranked.checkReply(&response, .prepare);
                try std.testing.expectError(error.InvalidRetainedReadResponse, ranked.checkReply(&response, .pin));
                response.token = null;
                try std.testing.expectError(error.InvalidRetainedReadResponse, ranked.checkReply(&response, .prepare));
                if (mode == .scoped) try ranked.checkReply(&response, .bind);
            }
        }

        test "retained read client search cohort binds unit passages to the ordered winner batch" {
            const Owner = @import("retained_read_owner.zig").Owner;
            const Peer = struct {
                mode: enum { payload_bound, unit_bound, wrong_unit, wrong_id, missing_chunk_id, wrong_key, wrong_revision, reordered, oversized },
                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const input = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer input.deinit();
                    try std.testing.expect(input.value.operation == .ranked_search and input.value.connection == 1);
                    const batch = input.value.ranked_units.?;
                    try std.testing.expect(batch.expand and batch.offset == 0);
                    var first = batch.keys[0];
                    if (self.mode == .wrong_key) first.envelope = "wrong";
                    var child = types.ChunkHit{
                        .id = @constCast("af1:chunk:ZA:Yw:1"),
                        .score = 2,
                        .stored_data = @constCast("{\"text\":\"match\"}"),
                        .artifact_ref = .{ .kind = .chunk, .document_id = @constCast("d"), .name = @constCast("c"), .chunk_id = 1 },
                    };
                    switch (self.mode) {
                        .unit_bound, .wrong_unit, .wrong_id => {
                            // Keep the sibling's public ID internally consistent.
                            // The wrong-ID case instead names a different window.
                            child.artifact_ref.?.window_index = 3;
                            child.artifact_ref.?.unit_id = if (self.mode == .wrong_unit) @constCast("q") else @constCast("p");
                            child.id = switch (self.mode) {
                                .wrong_unit => @constCast("af1:chunk:ZA:Yw:1:window:3:unit:cQ"),
                                .wrong_id => @constCast("af1:chunk:ZA:Yw:1:window:4:unit:cA"),
                                else => @constCast("af1:chunk:ZA:Yw:1:window:3:unit:cA"),
                            };
                        },
                        .missing_chunk_id => child.artifact_ref.?.chunk_id = null,
                        else => {},
                    }
                    var chunks: [types.max_canonical_hierarchy_matches_per_group + 1]types.ChunkHit = undefined;
                    @memset(&chunks, child);
                    const reply = Owner.UnitReply{
                        .token = input.value.token.?,
                        .read_revision = if (self.mode == .wrong_revision) 7 else 6,
                        .target_revision = 7,
                        .batch = .{ .offset = if (self.mode == .reordered) 1 else 0, .expand = true, .keys = &.{first} },
                        .rows = &.{.{ .hydrated = false, .stored_data = null, .chunk_hits = if (self.mode == .oversized) &chunks else chunks[0..1] }},
                    };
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
            const hit = types.SearchHit{
                .id = @constCast("af1:asset:ZA:dQ:unit:cA"),
                .stored_data = @constCast("{\"_hierarchy_unit_revision_token\":\"proof\"}"),
                .artifact_ref = .{ .kind = .asset, .document_id = @constCast("d"), .name = @constCast("u"), .unit_id = @constCast("p") },
            };
            for (std.meta.tags(@FieldType(Peer, "mode"))) |mode| {
                var peer = Peer{ .mode = mode };
                var client: Client = .{ .alloc = a, .executor = .{ .ptr = &peer, .vtable = &.{ .execute = Peer.execute } }, .uri = @constCast("http://peer"), .route = @constCast("route"), .schema_version = 5, .deadline_ns = std.math.maxInt(u64), .token = .{ .incarnation = 7, .sequence = 2, .slot = 0 }, .connection = 1 };
                var remote = Client.Ranked{ .client = &client, .proof = .{ .table_id = 2, .group_id = 3, .topology_epoch = 4, .schema_version = 5, .read_revision = 6, .target_revision = 7, .identity_generation = 9 }, .pinned = true };
                if (mode == .payload_bound or mode == .unit_bound) {
                    const rows = try remote.units(a, &.{&.{}}, &.{hit}, true);
                    defer @import("antfly_local_sources").storage_statement_read_fence.RankedRead.freeUnits(a, rows);
                    try std.testing.expect(!rows[0].hydrated);
                    try std.testing.expectEqualStrings("{\"text\":\"match\"}", rows[0].chunk_hits[0].stored_data.?);
                    const ref = rows[0].chunk_hits[0].artifact_ref.?;
                    if (mode == .unit_bound) {
                        try std.testing.expectEqualStrings("p", ref.unit_id.?);
                        try std.testing.expectEqual(3, ref.window_index.?);
                    } else try std.testing.expect(ref.unit_id == null);
                    try std.testing.expectEqual(1, remote.unit_offset);
                } else {
                    try std.testing.expectError(error.InvalidRetainedReadResponse, remote.units(a, &.{&.{}}, &.{hit}, true));
                    try std.testing.expectError(error.RetainedReadRestartRequired, remote.units(a, &.{&.{}}, &.{hit}, true));
                }
            }
        }

        test "retained read client rejects graph decisions from another pin or with a missing key" {
            const Peer = struct {
                reply: rpc.GraphDecisions,
                calls: usize = 0,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, _: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    const body = try std.json.Stringify.valueAlloc(a, self.reply, .{});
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
            const token: registry.Token = .{ .incarnation = 7, .sequence = 2, .slot = 0 };
            for ([_]bool{ false, true }) |wrong_pin| {
                var peer: Peer = .{ .reply = .{ .token = token, .allowed = if (wrong_pin) &.{ true, true } else &.{true} } };
                if (wrong_pin) peer.reply.token.sequence += 1;
                var client: Client = .{ .alloc = a, .executor = .{ .ptr = &peer, .vtable = &.{ .execute = Peer.execute } }, .uri = @constCast("http://peer"), .route = @constCast("route"), .schema_version = 5, .deadline_ns = std.math.maxInt(u64), .token = token, .connection = 1 };
                var remote = Client.Ranked{ .client = &client, .proof = undefined, .pinned = true };
                const keys: []const []const u8 = &.{ "a", "b" };
                try std.testing.expectError(error.RetainedReadSequenceMismatch, remote.authorizeGraphKeys(a, keys));
                try std.testing.expectEqual(0, peer.calls);
                remote.mode = .scoped;
                remote.scope_pending = true;
                try std.testing.expectError(error.InvalidRetainedReadResponse, remote.authorizeGraphKeys(a, keys));
                try std.testing.expectError(error.RetainedReadRestartRequired, remote.authorizeGraphKeys(a, keys));
                try std.testing.expectEqual(1, peer.calls);
            }
        }

        test "retained read client admission retries require an exact unpublished owner rejection" {
            const Operation = @FieldType(rpc.Request, "operation");
            for (std.meta.tags(Operation)) |operation| {
                const expected = switch (operation) {
                    .admit, .admit_graph, .capture, .ranked_prepare, .ranked_fence, .ranked_pin, .validate, .snapshot, .open => true,
                    else => false,
                };
                const pressure = switch (operation) {
                    .admit, .ranked_prepare, .ranked_fence, .ranked_pin => true,
                    else => false,
                };
                try std.testing.expectEqual(@as(?anyerror, if (expected) error.ReadUnavailable else null), unpublishedAdmissionError(operation, 503, true, "ReadUnavailable"));
                inline for (.{ error.IndexRebuilding, error.Backpressured }) |failure| {
                    try std.testing.expectEqual(@as(?anyerror, if (pressure) failure else null), unpublishedAdmissionError(operation, 503, true, @errorName(failure)));
                }
                for ([_]anyerror{ error.UnknownGroup, error.StorageReadTemporarilyUnavailable, error.NotLeader, error.GroupLeaderUnavailable, error.LeaderUnavailable }) |failure| {
                    try std.testing.expectEqual(@as(?anyerror, if (operation == .admit or operation == .ranked_prepare or operation == .ranked_fence) failure else null), unpublishedAdmissionError(operation, 503, true, @errorName(failure)));
                }
                for ([_][]const u8{ "ReadUnavailable", "IndexRebuilding", "Backpressured", "UnknownGroup", "StorageReadTemporarilyUnavailable", "NotLeader", "GroupLeaderUnavailable", "LeaderUnavailable" }) |reason| {
                    try std.testing.expect(unpublishedAdmissionError(operation, 503, false, reason) == null);
                    try std.testing.expect(unpublishedAdmissionError(operation, 409, true, reason) == null);
                }
                for ([_][]const u8{ "RetainedReadExpired", "ReadUnavailable\n", "IndexRebuilding\n", "Backpressured\n" }) |reason| {
                    try std.testing.expect(unpublishedAdmissionError(operation, 503, true, reason) == null);
                }
            }
        }

        test "retained read client SQL snapshot admission limits acquisition without shortening the retained lease" {
            const Peer = struct {
                calls: usize = 0,
                closes: usize = 0,

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const input = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer input.deinit();
                    const timeout = request.timeout_ms orelse return error.MissingDeadline;
                    var result = rpc.Response{};
                    switch (input.value.operation) {
                        .capture, .snapshot, .validate => {
                            try std.testing.expect(timeout > 0 and timeout <= 2000);
                            if (input.value.operation == .capture) {
                                try std.testing.expect(input.value.lease_ms > 0 and input.value.lease_ms <= 2000);
                                result.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                            } else if (input.value.operation == .snapshot) {
                                try std.testing.expectEqual(rpc.max_lease_ms, input.value.lease_ms);
                                result.token = .{ .incarnation = 1, .sequence = 2, .slot = 1 };
                            }
                        },
                        .renew_snapshot => {
                            try std.testing.expect(timeout > 2000);
                            try std.testing.expectEqual(2, input.value.token.?.sequence);
                        },
                        .close => self.closes += 1,
                        else => return error.UnexpectedOperation,
                    }
                    self.calls += 1;
                    const body = try rpc.encode(a, result);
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
            var peer: Peer = .{};
            const executor = http.RequestExecutor{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Peer.execute } };
            var route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            const execution_ns = time.monotonicNs() +| 15 * std.time.ns_per_s;
            route.admission_deadline_ns = 0;
            try std.testing.expectError(error.DeadlineExceeded, Client.captureSnapshotAdmission(a, executor, "http://peer", "rows", route, 5, execution_ns));
            route.admission_deadline_ns = execution_ns;
            try std.testing.expectError(error.DeadlineExceeded, Client.captureSnapshotAdmission(a, executor, "http://peer", "rows", route, 5, 0));
            try std.testing.expectEqual(0, peer.calls);
            {
                route.admission_deadline_ns = time.monotonicNs() +| 2 * std.time.ns_per_s;
                const fence = (try Client.captureSnapshotAdmission(a, executor, "http://peer", "rows", route, 5, execution_ns)).?;
                defer fence.deinit();
                const snapshot = try fence.captureSnapshot(a);
                defer snapshot.deinit();
                try fence.validate();
                Client.remoteFence(fence).?.sql_admission_deadline_ns = 0;
                try std.testing.expectError(error.DeadlineExceeded, fence.captureSnapshot(a));
                try std.testing.expectEqual(3, peer.calls);
                const child = Client.remoteSnapshot(snapshot).?;
                try std.testing.expectEqual(execution_ns, child.deadline_ns);
                try std.testing.expect(child.sql_admission_deadline_ns == null);
                try child.renewSnapshot(rpc.max_lease_ms);
            }
            try std.testing.expectEqual(2, peer.closes);
        }

        test "retained read client SQL owner rediscovery requires an acknowledged unpublished admission rejection" {
            const Case = struct {
                status: u16 = 503,
                body: []const u8 = "NotLeader",
                ack: ?[]const u8 = metadata.catalog_route_fence_ack_value,
                transport_error: ?anyerror = null,
                interrupt: bool = false,
                expired: bool = false,
                native: bool = false,
                expected: anyerror = error.RetainedReadRestartRequired,
            };
            const Step = enum { admit, statement, snapshot };
            const Fixture = struct {
                reply: Case,
                step: Step,
                stop: std.atomic.Value(bool) = .init(false),
                calls: usize = 0,
                connection: u128 = 0,
                cleanups: usize = 0,

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    const input = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer input.deinit();
                    if (input.value.operation == .cancel) {
                        try std.testing.expect(request.cancellation == null and input.value.connection == self.connection);
                        if (self.reply.interrupt) self.stop.store(true, .release);
                        self.cleanups += 1;
                        return error.ConnectionResetByPeer;
                    }
                    try std.testing.expect(input.value.token == null and request.cancellation != null);
                    if (self.step == .admit) {
                        try std.testing.expect(input.value.operation == .admit);
                        if (self.reply.interrupt) self.stop.store(true, .release);
                    } else {
                        try std.testing.expect(input.value.operation == .capture and input.value.connection != 0);
                        self.connection = input.value.connection;
                    }
                    self.calls += 1;
                    if (self.reply.transport_error) |failure| return failure;
                    const body = try a.dupe(u8, self.reply.body);
                    errdefer a.free(body);
                    const headers = try a.alloc(http.Header, @intFromBool(self.reply.ack != null));
                    errdefer a.free(headers);
                    if (self.reply.ack) |ack| {
                        const name = try a.dupe(u8, metadata.catalog_route_fence_ack_header);
                        errdefer a.free(name);
                        headers[0] = .{ .name = name, .value = try a.dupe(u8, ack) };
                    }
                    return .{ .status = self.reply.status, .body = body, .headers = headers };
                }
            };
            const a = std.testing.allocator;
            for ([_]Case{
                .{ .expected = error.NotLeader },
                .{ .ack = null },
                .{ .ack = "wrong" },
                .{ .status = 409 },
                .{ .status = 403, .interrupt = true, .expected = error.Forbidden },
                .{ .status = 401, .ack = null, .expected = error.Forbidden },
                .{ .body = "NotLeader\n" },
                .{ .body = "RetainedReadScopeChanged" },
                .{ .body = "ReadUnavailable", .expected = error.ReadUnavailable },
                .{ .body = "StorageReadTemporarilyUnavailable", .expected = error.ReadUnavailable },
                .{ .body = "StorageReadTemporarilyUnavailable", .ack = null },
                .{ .body = "StorageReadTemporarilyUnavailable", .ack = "wrong" },
                .{ .body = "StorageReadTemporarilyUnavailable", .status = 409 },
                .{ .body = "StorageReadTemporarilyUnavailable\n" },
                .{ .body = "StorageReadTemporarilyUnavailable", .native = true },
                .{ .body = "StorageReadTemporarilyUnavailable", .interrupt = true, .expected = error.Canceled },
                .{ .transport_error = error.StorageReadTemporarilyUnavailable },
                .{ .transport_error = error.NotLeader },
                .{ .transport_error = error.ReadUnavailable },
                .{ .transport_error = error.SqlStatementReadUnavailable },
                .{ .transport_error = error.ConnectionResetByPeer, .expected = error.ConnectionResetByPeer },
                .{ .transport_error = error.ConnectionClosed, .expected = error.ConnectionResetByPeer },
                .{ .transport_error = error.BrokenPipe, .expected = error.ConnectionResetByPeer },
                .{ .native = true },
                .{ .interrupt = true, .expected = error.Canceled },
                .{ .expired = true, .expected = error.DeadlineExceeded },
            }) |case| {
                for (std.meta.tags(Step)) |step| {
                    var fixture = Fixture{ .reply = case, .step = step };
                    const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
                    const deadline = if (case.expired) 0 else time.monotonicNs() +| 5 * std.time.ns_per_s;
                    var route = metadata.CatalogRouteFence{
                        .metadata_group_id = 1,
                        .catalog_revision = 1,
                        .table_id = 2,
                        .topology_epoch = 4,
                        .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } },
                        .admission_cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fixture.stop),
                    };
                    if (case.native) route.route.execution = .{ .native_local = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 9, .generation_instance = @splat(3), .data_generation = 4 } };
                    switch (step) {
                        .admit => try std.testing.expectError(case.expected, Client.admitStatement(a, executor, "http://peer", "rows", route, 5, deadline)),
                        .snapshot => try std.testing.expectError(case.expected, Client.captureSnapshotAdmission(a, executor, "http://peer", "rows", route, 5, deadline)),
                        .statement => {
                            route.admission_deadline_ns = deadline;
                            try std.testing.expectError(case.expected, Client.captureStatement(a, executor, "http://peer", "rows", route, 5, std.math.maxInt(u64)));
                        },
                    }
                    try std.testing.expectEqual(@as(usize, @intFromBool(!case.expired)), fixture.calls);
                    try std.testing.expectEqual(@as(usize, @intFromBool(!case.expired and step != .admit)), fixture.cleanups);
                }
            }
        }

        test "retained read client search cohort bounds graph and ranked cleanup to one owner allowance" {
            const Fixture = struct {
                local: usize = 0,
                graph: usize = 0,
                ranked: usize = 0,
                graph_ms: ?u32 = null,
                ranked_ms: ?u32 = null,
                unexpected: bool = false,
                cancel_on_dispatch: ?*std.atomic.Value(bool) = null,

                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if (self.ranked != 0) self.unexpected = true;
                    self.local += 1;
                }

                fn execute(raw: *anyopaque, _: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if ((request.cancellation != null) != (self.cancel_on_dispatch != null)) self.unexpected = true;
                    if (self.cancel_on_dispatch) |signal| signal.store(true, .release);
                    if (std.mem.startsWith(u8, request.uri, "http://graph/")) {
                        if (self.ranked != 0) self.unexpected = true;
                        self.graph += 1;
                        self.graph_ms = request.timeout_ms;
                    } else {
                        self.ranked += 1;
                        self.ranked_ms = request.timeout_ms;
                    }
                    return error.ConnectionResetByPeer;
                }
            };
            const a = std.testing.allocator;
            var fixture = Fixture{};
            const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            // A rejected owner and a completed query use the same path.
            // Expired immutable leases must still release all local memory.
            for ([_]bool{ false, true }) |expired| {
                for ([_]bool{ false, true }) |local| {
                    fixture = .{};
                    const rank = try Client.create(a, executor, "http://ranked", "rows", route, 5, 0);
                    rank.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    rank.cleanup_timeout_ms = if (expired) 0 else 80;
                    var ranked = Client.Ranked{ .client = rank, .proof = undefined };
                    const graph: Client.RetainedSnapshot = if (local)
                        .{ .ptr = &fixture, .vtable = &.{ .open = undefined, .release = Fixture.release } }
                    else child: {
                        const client = try Client.create(a, executor, "http://graph", "rows", route, 5, 0);
                        client.token = .{ .incarnation = 1, .sequence = 2, .slot = 1 };
                        break :child Client.localSnapshot(client);
                    };
                    ranked.deinitWithGraph(graph);
                    try std.testing.expect(!fixture.unexpected);
                    try std.testing.expectEqual(@as(usize, @intFromBool(local)), fixture.local);
                    try std.testing.expectEqual(@as(usize, @intFromBool(!expired and !local)), fixture.graph);
                    try std.testing.expectEqual(@as(usize, @intFromBool(!expired)), fixture.ranked);
                    if (expired) continue;
                    if (!local) try std.testing.expect(fixture.graph_ms.? > 0 and fixture.graph_ms.? <= 40);
                    try std.testing.expect(fixture.ranked_ms.? > 0 and fixture.ranked_ms.? <= 80);
                }
            }

            // No graph is still one immutable lease, never a zero-timeout RPC.
            // A cancellation inside graph close must also suppress ranked close.
            for ([_]enum { expired, cancelled, active, interrupted }{ .expired, .cancelled, .active, .interrupted }) |mode| {
                var signal = std.atomic.Value(bool).init(mode == .cancelled);
                fixture = .{ .cancel_on_dispatch = &signal };
                const rank = try Client.create(a, executor, "http://ranked", "rows", route, 5, 0);
                rank.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                rank.cleanup_timeout_ms = if (mode == .expired) 0 else 80;
                var ranked = Client.Ranked{
                    .client = rank,
                    .proof = undefined,
                    .cancelled = @import("antfly_cancellation").CancellationToken.fromAtomic(&signal),
                };
                if (mode == .interrupted) {
                    const child = try Client.create(a, executor, "http://graph", "rows", route, 5, 0);
                    child.token = .{ .incarnation = 1, .sequence = 2, .slot = 1 };
                    ranked.deinitWithGraph(Client.localSnapshot(child));
                } else ranked.deinit();
                try std.testing.expect(!fixture.unexpected);
                try std.testing.expectEqual(@as(usize, @intFromBool(mode == .active)), fixture.ranked);
                try std.testing.expectEqual(@as(usize, @intFromBool(mode == .interrupted)), fixture.graph);
            }
        }

        test "retained read client search cohort retires local snapshot forks before a shared remote cleanup" {
            const Fixture = struct {
                local: usize = 0,
                remote: usize = 0,
                expected_fences: usize = 0,
                first_timeout: ?u32 = null,
                bad_order: bool = false,

                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.local += 1;
                }

                fn execute(raw: *anyopaque, _: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if (self.local != 2 or request.cancellation != null) self.bad_order = true;
                    if (std.mem.startsWith(u8, request.uri, "http://fence/") != (self.remote < self.expected_fences)) self.bad_order = true;
                    if (self.remote == 0) self.first_timeout = request.timeout_ms;
                    self.remote += 1;
                    return error.ConnectionResetByPeer;
                }
            };
            const a = std.testing.allocator;
            var fixture = Fixture{};
            const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            var cleanup = Client.SnapshotCleanup{};
            defer cleanup.finish();
            // The second cut simulates a prefix captured before cancellation.
            for (0..2) |_| {
                for (0..64) |_| {
                    const client = try Client.create(a, executor, "http://peer", "rows", route, 5, 0);
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    cleanup.collect(&.{Client.localSnapshot(client)});
                }
                cleanup.collect(&.{.{ .ptr = &fixture, .vtable = &.{ .open = undefined, .release = Fixture.release } }});
                try std.testing.expectEqual(0, fixture.remote);
            }
            cleanup.finish();
            try std.testing.expect(!fixture.bad_order);
            try std.testing.expectEqual(2, fixture.local);
            try std.testing.expectEqual(128, fixture.remote);
            try std.testing.expectEqual(@as(?u32, 4), fixture.first_timeout);

            fixture = .{};
            for (0..2) |_| {
                for (0..64) |_| {
                    const client = try Client.create(a, executor, "http://peer", "rows", route, 5, 0);
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    cleanup.collectViews(&.{client.pages.bind(client, &Client.cursor_methods, null, null)});
                }
                cleanup.collectViews(&.{.{ .ptr = &fixture, .vtable = &.{ .next = undefined, .close = Fixture.release } }});
                try std.testing.expectEqual(0, fixture.remote);
            }
            cleanup.finish();
            try std.testing.expect(!fixture.bad_order);
            try std.testing.expectEqual(2, fixture.local);
            try std.testing.expectEqual(128, fixture.remote);
            try std.testing.expectEqual(@as(?u32, 4), fixture.first_timeout);

            // A successful open transfers its cursor handles into a merge.
            // Closing either the transfer alone or the containing statement
            // must not restart the timeout for each remote cursor.
            for ([_]bool{ false, true }) |one_relation| {
                fixture = .{};
                var merged: [2]reads.RelationalReadView = undefined;
                for (&merged) |*relation| {
                    var children: [65]reads.RelationalReadView = undefined;
                    for (children[0..64]) |*child| {
                        const client = try Client.create(a, executor, "http://peer", "rows", route, 5, 0);
                        client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                        child.* = client.pages.bind(client, &Client.cursor_methods, null, null);
                    }
                    children[64] = .{ .ptr = &fixture, .vtable = &.{ .next = undefined, .close = Fixture.release } };
                    relation.* = try Client.SnapshotCleanup.combine(a, &children, true);
                }
                if (one_relation) {
                    const complete = try Client.SnapshotCleanup.combine(a, &merged, true);
                    complete.deinit();
                } else {
                    Client.SnapshotCleanup.releaseViews(&merged);
                }
                try std.testing.expect(!fixture.bad_order);
                try std.testing.expectEqual(2, fixture.local);
                try std.testing.expectEqual(128, fixture.remote);
                try std.testing.expectEqual(@as(?u32, 4), fixture.first_timeout);
            }

            // A later alias failed after opening a prefix. Mirror the unwind
            // order: prefix, shared fences, completed relation. Expiry still
            // attempts both fences but must add no per-cursor wire delay.
            for ([_]bool{ false, true }) |expired| {
                fixture = .{ .expected_fences = 2 };
                var views: [7]reads.RelationalReadView = undefined;
                for (views[0..6]) |*view| {
                    const client = try Client.create(a, executor, "http://peer", "rows", route, 5, 0);
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    view.* = client.pages.bind(client, &Client.cursor_methods, null, null);
                }
                views[6] = .{ .ptr = &fixture, .vtable = &.{ .next = undefined, .close = Fixture.release } };
                const completed = try Client.SnapshotCleanup.combine(a, views[4..], true);
                cleanup.collectViews(views[0..4]);
                for (0..2) |_| {
                    const client = try Client.create(a, executor, "http://fence", "rows", route, 5, 0);
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    cleanup.collectFences(&.{Client.localFence(client)});
                }
                // Sharing one callback does not confer ownership of the ABI.
                cleanup.collectFences(&.{.{ .ptr = &fixture, .vtable = &.{ .validate = Client.validate, .open = undefined, .release = Fixture.release } }});
                cleanup.collectViews(&.{completed});
                try std.testing.expectEqual(2, fixture.local);
                try std.testing.expectEqual(0, fixture.remote);
                cleanup.finishUntil(if (expired) 0 else null);
                cleanup.finish();
                try std.testing.expect(!fixture.bad_order);
                try std.testing.expectEqual(@as(usize, if (expired) 2 else 8), fixture.remote);
                try std.testing.expectEqual(@as(?u32, if (expired) 1 else 64), fixture.first_timeout);
            }
        }

        test "retained read client renews the exact snapshot and fails closed on lost acknowledgement" {
            const Fixture = struct {
                registry_owner: *registry.Registry,
                calls: usize = 0,
                closed: usize = 0,
                lose_renewal: bool = false,
                expire_renewal: ?*Client = null,
                cancel_renewal: ?*std.atomic.Value(bool) = null,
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
                    if (self.expire_renewal) |client| client.deadline_ns = 0;
                    if (self.cancel_renewal) |signal| {
                        const cancellation = request.cancellation orelse return error.MissingCancellation;
                        signal.store(true, .release);
                        try std.testing.expect(cancellation.isCancelled());
                    } else try std.testing.expect(request.cancellation == null);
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
            var probe = Fixture{ .registry_owner = &lifetime };
            const expiring = try lifetime.insert(Fixture.scope, client.connection, now, now + std.time.ns_per_s, .{ .ptr = &probe, .close = Fixture.release, .kind = .snapshot });
            const owner: @import("retained_read_owner.zig").Owner = .{ .registry = &lifetime, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined } } };
            try std.testing.expectError(error.InvalidRetainedReadToken, rpc.execute(a, owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5 }));
            try std.testing.expectError(error.RetainedReadScopeChanged, rpc.execute(a, owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5, .token = expiring, .connection = 0 }));
            // Failure to allocate the acknowledgement cannot mutate retention.
            var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            try std.testing.expectError(error.OutOfMemory, rpc.execute(failing.allocator(), owner, Fixture.scope, "rows", .{ .operation = .renew_snapshot, .schema_version = 5, .token = expiring, .connection = client.connection, .lease_ms = rpc.max_lease_ms }));
            // Borrowing at expiry reclaims an idle cut synchronously. It
            // cannot be the live cut for the cancellation and ACK checks.
            try std.testing.expectError(error.RetainedReadExpired, lifetime.borrow(expiring, Fixture.scope, .snapshot, now + std.time.ns_per_s));
            try std.testing.expectEqual(1, probe.closed);
            client.token = try lifetime.insert(Fixture.scope, client.connection, now, now + std.time.ns_per_s, .{ .ptr = &fixture, .close = Fixture.release, .kind = .snapshot });
            const original = client.token;
            try std.testing.expect(!std.meta.eql(expiring, original));
            try std.testing.expectError(error.RetainedReadNotFound, lifetime.borrow(expiring, Fixture.scope, .snapshot, now));
            try std.testing.expectError(error.RetainedReadNotFound, lifetime.renewSnapshot(expiring, Fixture.scope, client.connection, now, request_deadline));
            try std.testing.expectEqual(1, probe.closed);
            try std.testing.expectError(error.InvalidRetainedReadLease, client.renewSnapshot(0));
            try std.testing.expectError(error.InvalidRetainedReadLease, client.renewSnapshot(rpc.max_lease_ms + 1));
            try std.testing.expectEqual(0, fixture.calls);
            try std.testing.expectError(error.DeadlineExceeded, Client.renewRetainedSnapshot(client, 0));
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            try std.testing.expectEqual(0, fixture.calls);
            // A cancelled request never dispatches. A late successful ACK
            // must not permit further join work or leak the request signal
            // into the next ordinary renewal or final cleanup.
            var signal = std.atomic.Value(bool).init(true);
            const cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&signal);
            const snapshot = Client.localSnapshot(client);
            try std.testing.expectError(error.Canceled, Client.renewJoinSnapshot(snapshot, request_deadline, cancellation));
            try std.testing.expectEqual(0, fixture.calls);
            signal.store(false, .release);
            fixture.cancel_renewal = &signal;
            try std.testing.expectError(error.Canceled, Client.renewJoinSnapshot(snapshot, request_deadline, cancellation));
            fixture.cancel_renewal = null;
            try std.testing.expectEqual(1, fixture.calls);
            try client.renewSnapshot(rpc.max_lease_ms);
            try Client.renewRetainedSnapshot(client, now + 5 * std.time.ns_per_s);
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            try std.testing.expectEqual(original, client.token);
            try client.renewSnapshot(1000);
            try std.testing.expectEqual(request_deadline, client.deadline_ns);
            var pinned = try lifetime.borrow(original, Fixture.scope, .snapshot, now + 2 * std.time.ns_per_s);
            pinned.deinit();
            // Let the owner renew, then expire the caller's budget during
            // transport. No sleeps and no ambiguous transport failure.
            fixture.expire_renewal = client;
            try std.testing.expectError(error.DeadlineExceeded, client.renewSnapshot(rpc.max_lease_ms));
            try std.testing.expect(!client.poisoned.load(.acquire));
            fixture.expire_renewal = null;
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

        test "retained read client closes a late snapshot fork once after cancellation or failed renewal" {
            const Fixture = struct {
                client: *Client = undefined,
                signal: std.atomic.Value(bool) = .init(false),
                cancel: bool,
                opens: usize = 0,
                renewals: usize = 0,
                cursor_closes: usize = 0,
                snapshot_closes: usize = 0,
                const cursor = registry.Token{ .incarnation = 1, .sequence = 2, .slot = 1 };

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) anyerror!http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    switch (parsed.value.operation) {
                        .snapshot, .open_snapshot => {
                            self.opens += 1;
                            const cancellation = request.cancellation orelse return error.MissingCancellation;
                            if (self.cancel) {
                                self.signal.store(true, .release);
                                try std.testing.expect(cancellation.isCancelled());
                            } else {
                                // Complete the other session's failed heartbeat
                                // while this successful fork is still in flight.
                                try std.testing.expectError(error.ConnectionResetByPeer, Client.renewRetainedSnapshot(self.client, null));
                            }
                        },
                        .renew_snapshot => {
                            self.renewals += 1;
                            return error.ConnectionResetByPeer;
                        },
                        .close => {
                            try std.testing.expect(request.cancellation == null);
                            const token = parsed.value.token.?;
                            if (std.meta.eql(cursor, token)) {
                                self.cursor_closes += 1;
                            } else {
                                try std.testing.expectEqual(self.client.token, token);
                                self.snapshot_closes += 1;
                            }
                        },
                        else => return error.UnexpectedOperation,
                    }
                    const body = try std.json.Stringify.valueAlloc(a, rpc.Response{ .token = cursor }, .{});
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
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            // Exercise the fence-to-snapshot fork before the cursor cases.
            // The remote returns a token despite observing cancellation.
            {
                var fixture: Fixture = .{ .cancel = true };
                {
                    const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
                    const client = try Client.create(a, executor, "http://peer", "rows", route, 5, null);
                    defer Client.close(client);
                    fixture.client = client;
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    client.fence_cancellation = .fromAtomic(&fixture.signal);
                    try std.testing.expectError(error.Canceled, Client.captureSnapshot(client, a));
                    try std.testing.expectError(error.Canceled, Client.captureSnapshotWithIndexes(client, a, .{ .graphs = &.{"links"} }));
                    try std.testing.expectEqual(1, fixture.opens);
                    try std.testing.expectEqual(1, fixture.cursor_closes);
                    try std.testing.expectEqual(0, fixture.snapshot_closes);
                }
                try std.testing.expectEqual(1, fixture.snapshot_closes);
                try std.testing.expectEqual(1, fixture.cursor_closes);
            }
            for ([_]bool{ false, true }) |cancel| {
                var fixture: Fixture = .{ .cancel = cancel };
                {
                    const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
                    const client = try Client.create(a, executor, "http://peer", "rows", route, 5, 0);
                    defer Client.close(client);
                    fixture.client = client;
                    client.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                    const opts: types.ScanOptions = .{ .relational_query = .{ .fields = &.{} }, .cancellation = @import("antfly_cancellation").CancellationToken.fromAtomic(&fixture.signal) };
                    const expected: anyerror = if (cancel) error.Canceled else error.RetainedReadRestartRequired;
                    try std.testing.expectError(expected, Client.openSnapshot(client, a, "", "", opts));
                    try std.testing.expectError(expected, Client.openSnapshot(client, a, "", "", opts));
                    try std.testing.expectEqual(0, client.deadline_ns);
                    try std.testing.expectEqual(1, fixture.opens);
                    try std.testing.expectEqual(@as(usize, @intFromBool(!cancel)), fixture.renewals);
                    try std.testing.expectEqual(1, fixture.cursor_closes);
                    try std.testing.expectEqual(0, fixture.snapshot_closes);
                }
                try std.testing.expectEqual(1, fixture.snapshot_closes);
            }
        }

        test "retained read client search cohort forwards cancellation during admission capture and validation but still cancels unknown handles" {
            const Probe = struct {
                signal: std.atomic.Value(bool) = .init(false),
                interrupted: usize = 0,
                cleanups: usize = 0,
                signed_closes: usize = 0,

                const auth = @import("antfly_local_sources").common_relation_owner_authority;
                const persistence = @import("antfly_local_sources").common_topology_records.RelationPersistence;
                const owner: persistence.Owner = .{ .issuer_node_id = 1, .connection_id = @splat(1), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 4, .principal_digest = @splat(5) };
                const descriptor: persistence.Descriptor = .{ .kind = .temporary, .owner_node_id = 2, .owner_store_id = 3, .generation_instance = @splat(8), .data_generation = 9, .owner = owner };
                const key = "test-only-temporary-relation-grant";

                fn sign(_: *anyopaque, alloc: std.mem.Allocator, subject: persistence.Owner, scope: auth.Scope) ![]u8 {
                    return auth.sign(alloc, key, "test", subject, scope, 100);
                }

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const probe: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    if (parsed.value.operation == .cancel or parsed.value.operation == .close) {
                        try std.testing.expect(request.cancellation == null);
                        if (parsed.value.operation == .close) {
                            for (request.headers) |h| {
                                if (!std.mem.eql(u8, h.name, auth.header)) continue;
                                const scope: auth.Scope = .{ .purpose = .read, .table_id = 2, .group_id = 3, .descriptor_fingerprint = try descriptor.fingerprint(), .body_digest = auth.bodyDigest(request.body) };
                                _ = try auth.verify(a, key, "test", scope, descriptor, 101, h.value);
                                probe.signed_closes += 1;
                            }
                        }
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
            // The prior call left the token canceled. A local rejection must
            // never start a cleanup RPC or spend time on an unreachable peer.
            try std.testing.expectError(error.Canceled, Client.Ranked.prepare(a, executor, "http://peer", "docs", route, 5, "{}", null, null, route.admission_cancellation, .fenced, 0));
            try std.testing.expectError(error.Canceled, Client.capture(a, executor, "http://peer", "docs", route, 5, null));
            probe.signal.store(false, .release);
            try std.testing.expectError(error.DeadlineExceeded, Client.Ranked.prepare(a, executor, "http://peer", "docs", route, 5, "{}", null, 0, null, .fenced, 0));
            try std.testing.expectError(error.DeadlineExceeded, Client.capture(a, executor, "http://peer", "docs", route, 5, 0));
            try std.testing.expectEqual(@as(usize, 3), probe.interrupted);
            try std.testing.expectEqual(@as(usize, 1), probe.cleanups);
            // The cancelled call above poisons its transport. Check the
            // independent deadline path on a newly admitted client.
            const fresh = try Client.create(a, executor, "http://peer", "docs", route, 5, null);
            defer fresh.destroy();
            const execution = fresh.deadline_ns;
            fresh.ranked_admission_deadline_ns = 0;
            var ranked = Client.Ranked{ .client = fresh, .proof = undefined, .pinned = true };
            // Placement borrows the admission allowance. Execution of the
            // background reduction still has its original statement deadline.
            try std.testing.expectEqual(execution, fresh.rpcDeadline(.{ .operation = .ranked_background, .schema_version = 5 }));
            try std.testing.expectError(error.DeadlineExceeded, ranked.retainedPlacement());
            for ([_]@FieldType(rpc.Request, "operation"){ .ranked_prepare, .ranked_pin, .ranked_align }) |operation| {
                try std.testing.expectError(error.DeadlineExceeded, ranked.invoke(a, .{ .operation = operation, .schema_version = 5 }));
                try std.testing.expectEqual(execution, fresh.rpcDeadline(.{ .operation = .ranked_search, .schema_version = 5 }));
            }
            var exhausted = std.heap.FixedBufferAllocator.init(&.{});
            var copy = client.*;
            copy.alloc = exhausted.allocator();
            copy.cancelUnknown();
            copy.native_descriptor = Probe.descriptor;
            copy.owner_minter = .{ .ptr = &probe, .sign_fn = Probe.sign, .owner = Probe.owner };
            copy.releaseRemote(.{ .operation = .close, .token = copy.token, .schema_version = copy.schema_version });
            try std.testing.expectEqual(@as(usize, 3), probe.cleanups);
            try std.testing.expectEqual(@as(usize, 1), probe.signed_closes);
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
            var ranked = Client.Ranked{ .client = client, .proof = undefined, .pinned = true };
            try std.testing.expectError(error.DeadlineExceeded, ranked.placementUntil(0));
            try std.testing.expectEqual(0, fixture.calls);
            try std.testing.expectError(error.ConnectionResetByPeer, ranked.retainedPlacement());
            try std.testing.expect(!client.poisoned.load(.acquire));
            try std.testing.expectEqual(1, fixture.calls);
            fixture.calls = 0;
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

        test "retained read client search cohort uses delivery evidence only for unpublished admission" {
            const Fixture = struct {
                state: http.RequestDeliveryTracker.State,
                failure: anyerror,
                calls: usize = 0,

                fn execute(raw: *anyopaque, _: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.calls += 1;
                    const tracker = req.delivery_tracker orelse return error.MissingDeliveryTracker;
                    switch (self.state) {
                        .not_sent => tracker.markNotSent(),
                        .may_have_been_sent => tracker.markMayHaveBeenSent(),
                        .unknown => {},
                    }
                    return self.failure;
                }
            };
            const alloc = std.testing.allocator;
            for ([_]http.RequestDeliveryTracker.State{ .not_sent, .unknown, .may_have_been_sent }) |state| {
                for ([_]anyerror{ error.ConcurrencyUnavailable, error.ConnectionRefused, error.ConnectionResetByPeer, error.Timeout, error.SocketUnconnected, error.ConnectionReset, error.ConnectionAborted, error.BrokenPipe, error.ConnectionClosed, error.NotConnected }) |failure| {
                    const transport: anyerror = switch (failure) {
                        error.ConcurrencyUnavailable, error.ConnectionRefused, error.Timeout => failure,
                        else => error.ConnectionResetByPeer,
                    };
                    for ([_]@FieldType(rpc.Request, "operation"){ .admit, .capture, .ranked_prepare, .ranked_fence, .ranked_pin, .validate, .ranked_search, .next }) |operation| {
                        for ([_]Client.CallPhase{ .ordinary, .ranked_admission }) |phase| {
                            var fixture: Fixture = .{ .state = state, .failure = failure };
                            const client = try Client.create(alloc, .{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
                            defer client.destroy();
                            const request = rpc.Request{ .operation = operation, .connection = client.connection, .schema_version = 5, .lease_ms = 1000 };
                            var dispatched = false;
                            const before_fence = switch (operation) {
                                .admit, .capture => phase == .ranked_admission,
                                .ranked_prepare, .ranked_fence => true,
                                else => false,
                            };
                            const scheduler = switch (operation) {
                                .admit, .ranked_prepare, .ranked_fence, .ranked_pin => true,
                                else => false,
                            };
                            const expected = if (state != .not_sent) transport else if (scheduler and failure == error.ConcurrencyUnavailable)
                                error.Backpressured
                            else if (before_fence and failure == error.ConnectionRefused)
                                error.RankedOwnerNotContacted
                            else
                                transport;
                            try std.testing.expectError(expected, client.callInPhase(alloc, request, null, client.rpcDeadline(request), &dispatched, phase));
                            try std.testing.expect(client.poisoned.load(.acquire));
                            try std.testing.expectEqual(state != .not_sent, dispatched);
                            try std.testing.expectEqual(@as(usize, 1), fixture.calls);
                        }
                    }
                }
            }
        }

        test "retained read client preserves canonical admission, normalization and graph failures without replay" {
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
            const Case = struct { mode: ?Client.Ranked.Mode = null, phase: Client.CallPhase = .ordinary, operation: @FieldType(rpc.Request, "operation") = .normalize, status: u16 = 400, body: []const u8 = "RelationalCheckViolation", ack: bool = true, vector: bool = false, expected: anyerror = error.RetainedReadRestartRequired };
            for ([_]Case{
                .{ .operation = .capture, .status = 503, .body = "NotLeader" },
                .{ .operation = .capture, .status = 503, .body = "StorageReadTemporarilyUnavailable" },
                .{ .operation = .capture, .phase = .ranked_admission, .status = 503, .body = "StorageReadTemporarilyUnavailable" },
                .{ .operation = .next, .status = 503, .body = "StorageReadTemporarilyUnavailable" },
                .{ .operation = .capture, .phase = .ranked_admission, .status = 503, .body = "NotLeader" },
                .{ .operation = .validate, .status = 503, .body = "NotLeader" },
                .{ .operation = .open, .status = 503, .body = "NotLeader" },
                .{ .operation = .snapshot, .status = 503, .body = "NotLeader" },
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
                .{ .operation = .admit, .status = 503, .body = "NotLeader", .expected = error.NotLeader },
                .{ .operation = .admit, .status = 503, .body = "NotLeader", .ack = false },
                .{ .operation = .admit, .status = 409, .body = "NotLeader" },
                .{ .operation = .next, .status = 503, .body = "NotLeader" },
                .{ .operation = .admit, .status = 503, .body = "UnknownGroup", .expected = error.UnknownGroup },
                .{ .operation = .admit, .status = 503, .body = "UnknownGroup", .ack = false },
                .{ .operation = .admit, .status = 503, .body = "StorageReadTemporarilyUnavailable", .expected = error.StorageReadTemporarilyUnavailable },
                .{ .operation = .admit, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .admit, .status = 503, .body = "TopologyChanged", .ack = false },
                .{ .operation = .admit, .status = 409, .body = "TopologyChanged" },
                .{ .operation = .ranked_prepare, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .ranked_fence, .mode = .published, .status = 503, .body = "PublishedOwnerDisplaced" },
                .{ .operation = .ranked_pin, .mode = .published, .status = 422, .body = "UnsupportedQueryRequest", .expected = error.UnsupportedQueryRequest },
                .{ .operation = .ranked_pin, .mode = .published, .status = rpc.errorStatus(error.UnsupportedHierarchyGrouping), .body = "UnsupportedHierarchyGrouping", .expected = error.UnsupportedHierarchyGrouping },
                .{ .operation = .ranked_prepare, .mode = .fenced, .status = rpc.errorStatus(error.ValueSearchLimitExceeded), .body = "ValueSearchLimitExceeded", .expected = error.ValueSearchLimitExceeded },
                .{ .operation = .ranked_pin, .mode = .published, .status = rpc.errorStatus(error.ValueSearchRequiresScan), .body = "ValueSearchRequiresScan", .expected = error.ValueSearchRequiresScan },
                .{ .operation = .ranked_pin, .mode = .published, .status = 422, .body = "UnsupportedHierarchyGrouping", .ack = false },
                .{ .operation = .ranked_search, .mode = .published, .status = 422, .body = "UnsupportedHierarchyGrouping" },
                .{ .operation = .ranked_prepare, .mode = .fenced, .status = 400, .body = "InvalidQueryRequest", .expected = error.InvalidQueryRequest },
                .{ .operation = .ranked_pin, .mode = .published, .status = 422, .body = "UnsupportedQueryRequest", .ack = false },
                .{ .operation = .ranked_pin, .mode = .published, .status = 503, .body = "UnsupportedQueryRequest" },
                .{ .operation = .ranked_search, .mode = .published, .status = 422, .body = "UnsupportedQueryRequest" },
                .{ .operation = .ranked_pin, .mode = .published, .status = 503, .body = "PublishedOwnerDisplaced", .expected = error.PublishedOwnerDisplaced },
                .{ .operation = .ranked_pin, .mode = .published, .status = 503, .body = "PublishedOwnerDisplaced", .ack = false },
                .{ .operation = .ranked_pin, .mode = .published, .status = 409, .body = "PublishedOwnerDisplaced" },
                .{ .operation = .ranked_pin, .mode = .fenced, .status = 503, .body = "PublishedOwnerDisplaced" },
                .{ .operation = .ranked_fence, .status = 503, .body = "PublishedOwnerDisplaced" },
                .{ .operation = .ranked_temporal, .mode = .published, .status = 503, .body = "PublishedOwnerDisplaced" },
                .{ .operation = .ranked_fence, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .ranked_pin, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .ranked_pin, .status = 503, .body = "TopologyChanged", .ack = false },
                .{ .operation = .ranked_pin, .status = 409, .body = "TopologyChanged" },
                .{ .operation = .capture, .status = 503, .body = "TopologyChanged" },
                .{ .operation = .capture, .phase = .ranked_admission, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .capture, .phase = .ranked_admission, .status = 503, .body = "TopologyChanged", .ack = false },
                .{ .operation = .capture, .phase = .ranked_admission, .status = 409, .body = "TopologyChanged" },
                .{ .operation = .validate, .status = 503, .body = "TopologyChanged" },
                .{ .operation = .validate, .phase = .ranked_admission, .status = 503, .body = "TopologyChanged", .expected = error.TopologyChanged },
                .{ .operation = .validate, .phase = .ranked_admission, .status = 503, .body = "TopologyChanged", .ack = false },
                .{ .operation = .ranked_validate, .status = 503, .body = "TopologyChanged" },
                .{ .operation = .ranked_temporal, .status = 503, .body = "TopologyChanged" },

                .{ .operation = .ranked_prepare, .status = 503, .body = "ReadUnavailable", .expected = error.ReadUnavailable },
                .{ .operation = .ranked_pin, .status = 503, .body = "ReadUnavailable", .expected = error.ReadUnavailable },
                .{ .operation = .ranked_pin, .status = 503, .body = "ReadUnavailable", .ack = false },
                .{ .operation = .ranked_temporal, .status = 503, .body = "ReadUnavailable" },
                .{ .operation = .ranked_validate, .status = 503, .body = "ReadUnavailable" },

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
                var request: rpc.Request = .{ .operation = case.operation, .ranked_v1 = case.mode, .connection = client.connection, .schema_version = 5, .lease_ms = 1000, .token = client.token };
                if (case.vector) request.query = .{ .fields = &.{}, .tenant_vector = .{ .index = "dense", .vector = &.{ 1, 0 }, .k = 1 } };
                try std.testing.expectError(case.expected, client.callInPhase(alloc, request, null, client.rpcDeadline(request), null, case.phase));
                try std.testing.expect(client.poisoned.load(.acquire));
                try std.testing.expectError(error.RetainedReadRestartRequired, client.call(request));
                try std.testing.expectEqual(@as(usize, 1), fixture.calls);
            }
        }

        test "retained read client requires exact text acknowledgement before rows and closes only the rejected cursor" {
            const Fixture = struct {
                mode: u8,
                opens: usize = 0,
                pages: usize = 0,
                cancels: usize = 0,
                closes: usize = 0,
                cursor_connection: u128 = 0,
                canceled_connection: u128 = 0,
                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    var reply: rpc.Response = .{ .token = .{ .incarnation = 1, .sequence = 2, .slot = 0 } };
                    switch (parsed.value.operation) {
                        .open_snapshot => {
                            try std.testing.expect(parsed.value.lease_ms > 0 and parsed.value.lease_ms <= 1000);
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
                        .close => {
                            try std.testing.expectEqual(reply.token.?, parsed.value.token.?);
                            self.closes += 1;
                            // Losing the close acknowledgement must not cause a
                            // second close or a fallback connection cancellation.
                            if (self.mode == 3) return error.ConnectionResetByPeer;
                        },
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
            for (0..4) |mode| {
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
                try std.testing.expectEqual(@as(usize, 0), source.cancels);
                // A known cursor closes on failed verification or on normal
                // view release. Neither operation tears down its siblings.
                try std.testing.expectEqual(@as(usize, 1), source.closes);
            }
            var lost: Fixture = .{ .mode = 0 };
            const shared = try Client.create(a, .{ .ptr = &lost, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } }, "http://peer", "rows", .{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } }, 5, null);
            defer shared.destroy();
            shared.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            const original_deadline = shared.deadline_ns;
            try std.testing.expectError(error.DeadlineExceeded, Client.openSnapshot(shared, a, "", "", .{ .relational_query = .{ .fields = &.{} }, .execution_deadline_ns = 0 }));
            try std.testing.expectEqual(0, lost.cancels);
            try std.testing.expectEqual(0, lost.cursor_connection);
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

        test "retained graph RPCs borrow cancellation per call and preserve definitive owner denial" {
            const Fixture = struct {
                capture: std.atomic.Value(bool) = .init(false),
                current: std.atomic.Value(bool) = .init(false),
                invokes: usize = 0,
                closes: usize = 0,
                const child = registry.Token{ .incarnation = 1, .sequence = 2, .slot = 1 };
                fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    var status: u16 = 200;
                    const body = switch (parsed.value.operation) {
                        .graph_snapshot => snapshot: {
                            const signal = request.cancellation orelse return error.MissingCancellation;
                            try std.testing.expect(!signal.isCancelled());
                            break :snapshot try std.json.Stringify.valueAlloc(a, rpc.Response{ .token = child }, .{});
                        },
                        .graph_invoke => invoked: {
                            try std.testing.expectEqual(child, parsed.value.token.?);
                            self.invokes += 1;
                            if (self.invokes == 2) {
                                // An ordinary invocation cannot inherit either
                                // the fork's request or the previous call.
                                try std.testing.expect(request.cancellation == null);
                            } else {
                                const signal = request.cancellation orelse return error.MissingCancellation;
                                try std.testing.expect(!signal.isCancelled());
                                self.current.store(true, .release);
                                try std.testing.expect(signal.isCancelled());
                            }
                            if (self.invokes == 3) status = 403;
                            break :invoked try a.dupe(u8, if (status == 403) "RowPolicyDenied" else "{}");
                        },
                        .close => closed: {
                            try std.testing.expect(request.cancellation == null);
                            try std.testing.expectEqual(child, parsed.value.token.?);
                            self.closes += 1;
                            break :closed try a.dupe(u8, "{}");
                        },
                        else => return error.UnexpectedOperation,
                    };
                    errdefer a.free(body);
                    const headers = try a.alloc(http.Header, 1);
                    errdefer a.free(headers);
                    const name = try a.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer a.free(name);
                    headers[0] = .{ .name = name, .value = try a.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = status, .body = body, .headers = headers };
                }
            };
            const a = std.testing.allocator;
            var fixture: Fixture = .{};
            const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            const parent = try Client.create(a, executor, "http://peer", "docs", route, 5, null);
            defer parent.destroy();
            parent.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
            parent.fence_cancellation = .fromAtomic(&fixture.capture);
            {
                const graph = try Client.captureGraph(parent, a, .{ .table = "docs", .table_id = 2, .catalog_json = "{}", .cut_id = @splat('a'), .ttl_now_ns = 1, .expires_ms = std.math.maxInt(u64) });
                defer graph.deinit();
                fixture.capture.store(true, .release);
                const current = @import("antfly_cancellation").CancellationToken.fromAtomic(&fixture.current);
                try std.testing.expectError(error.Canceled, graph.invokeWithCancellation(a, "{}", current));
                try std.testing.expectError(error.Canceled, graph.invokeWithCancellation(a, "{}", current));
                try std.testing.expectEqual(1, fixture.invokes);
                const response = try graph.invoke(a, "{}");
                defer a.free(response);
                try std.testing.expectEqualStrings("{}", response);
                fixture.current.store(false, .release);
                try std.testing.expectError(error.RowPolicyDenied, graph.invokeWithCancellation(a, "{}", current));
                try std.testing.expectEqual(3, fixture.invokes);
            }
            try std.testing.expectEqual(1, fixture.closes);
        }

        test "retained read client search cohort cancels only the unacknowledged snapshot fork" {
            const Failure = enum { dropped, decode_oom, missing, echoed_parent, wrong_owner };
            const Fixture = struct {
                lifetime: *registry.Registry,
                failure: Failure,
                decoder: *std.testing.FailingAllocator,
                parent: u128 = 0,
                sibling: u128 = 0,
                missing: u128 = 0,
                canceled: u128 = 0,
                cancellations: usize = 0,
                opened: usize = 0,
                closed: usize = 0,
                fences: usize = 0,

                const scope = registry.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
                const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };

                fn capture(raw: *anyopaque, _: std.mem.Allocator, _: metadata.CatalogRouteFence, _: u64, _: []const u8, _: types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.StatementReadFence {
                    return .{ .ptr = raw, .vtable = &.{ .validate = validate, .open = undefined, .capture_snapshot = fork, .release = release } };
                }
                fn validate(_: *anyopaque) !void {}
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.fences += 1;
                }
                fn fork(raw: *anyopaque, _: std.mem.Allocator) !Client.RetainedSnapshot {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.opened += 1;
                    return .{ .ptr = raw, .vtable = &.{ .open = undefined, .release = close } };
                }
                fn close(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.closed += 1;
                }
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, alloc, request.body, .{});
                    defer parsed.deinit();
                    const input = parsed.value;
                    var body = try rpc.execute(alloc, .{ .registry = self.lifetime, .source = .{ .ptr = self, .route_fence = route, .remote_statement_fences_safe = true, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } } }, scope, "rows", input);
                    errdefer alloc.free(body);
                    switch (input.operation) {
                        .capture => self.parent = input.connection,
                        .snapshot => if (self.opened == 1) {
                            self.sibling = input.connection;
                        } else {
                            self.missing = input.connection;
                            // The registry already owns the child. Fail only
                            // the reply, after the local client was allocated.
                            switch (self.failure) {
                                .dropped => return error.ConnectionResetByPeer,
                                .decode_oom => self.decoder.fail_index = self.decoder.alloc_index,
                                .missing, .echoed_parent, .wrong_owner => {
                                    const replacement = try rpc.encode(alloc, .{ .token = switch (self.failure) {
                                        .missing => null,
                                        .echoed_parent => input.token,
                                        .wrong_owner => .{ .incarnation = 2, .sequence = 3, .slot = 2 },
                                        else => unreachable,
                                    } });
                                    alloc.free(body);
                                    body = replacement;
                                },
                            }
                        },
                        .cancel => {
                            if (request.cancellation != null) return error.UnexpectedCancellation;
                            self.canceled = input.connection;
                            self.cancellations += 1;
                        },
                        else => {},
                    }
                    const headers = try alloc.alloc(http.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer alloc.free(name);
                    headers[0] = .{ .name = name, .value = try alloc.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = 200, .body = body, .headers = headers };
                }
            };
            const a = std.testing.allocator;
            for (std.meta.tags(Failure)) |failure| {
                var lifetime = try registry.Registry.init(a, std.testing.io, 1, 8, 8, 30 * std.time.ns_per_s);
                defer lifetime.deinit();
                var decoder = std.testing.FailingAllocator.init(a, .{});
                var fixture = Fixture{ .lifetime = &lifetime, .failure = failure, .decoder = &decoder };
                const executor = http.RequestExecutor{ .ptr = &fixture, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Fixture.execute } };
                {
                    const fence = (try Client.capture(a, executor, "http://peer", "rows", Fixture.route, 5, null)).?;
                    defer fence.deinit();
                    const sibling = try fence.captureSnapshot(a);
                    defer sibling.deinit();
                    var exhausted = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
                    try std.testing.expectError(error.OutOfMemory, fence.captureSnapshot(exhausted.allocator()));
                    try std.testing.expectEqual(1, fixture.opened);
                    try std.testing.expectEqual(0, fixture.cancellations);
                    const expected: anyerror = switch (failure) {
                        .dropped => error.ConnectionResetByPeer,
                        .decode_oom => error.OutOfMemory,
                        .missing, .echoed_parent, .wrong_owner => error.InvalidRetainedReadResponse,
                    };
                    try std.testing.expectError(expected, fence.captureSnapshot(decoder.allocator()));
                    try std.testing.expectEqual(2, fixture.opened);
                    try std.testing.expectEqual(1, fixture.closed);
                    try std.testing.expectEqual(0, fixture.fences);
                    try std.testing.expectEqual(1, fixture.cancellations);
                    try std.testing.expect(fixture.parent != fixture.missing and fixture.sibling != fixture.missing);
                    try std.testing.expectEqual(fixture.missing, fixture.canceled);
                    // Only a transport failure poisoned the parent client.
                    if (failure != .dropped) try fence.validate();
                    try sibling.renew(null);
                }
                try std.testing.expectEqual(2, fixture.closed);
                try std.testing.expectEqual(1, fixture.fences);
            }
        }

        test "retained read client search cohort isolates lost graph and cursor acknowledgements" {
            const Peer = struct {
                dispatched: u128 = 0,
                canceled: u128 = 0,
                calls: usize = 0,

                fn execute(raw: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var parsed = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
                    defer parsed.deinit();
                    self.calls += 1;
                    switch (parsed.value.operation) {
                        .graph_snapshot, .graph_open, .open => self.dispatched = parsed.value.connection,
                        .cancel => {
                            try std.testing.expect(request.cancellation == null);
                            self.canceled = parsed.value.connection;
                        },
                        else => return error.TestUnexpectedResult,
                    }
                    return error.ConnectionResetByPeer;
                }
            };
            const a = std.testing.allocator;
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            const opts: types.ScanOptions = .{ .relational_query = .{ .fields = &.{} } };
            for (0..3) |i| {
                var peer = Peer{};
                const executor = http.RequestExecutor{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Peer.execute } };
                const parent = try Client.create(a, executor, "http://peer", "rows", route, 5, null);
                defer parent.destroy();
                parent.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
                switch (i) {
                    0 => try std.testing.expectError(error.ConnectionResetByPeer, Client.captureGraph(parent, a, .{ .table = "rows", .table_id = 2, .catalog_json = "{}", .cut_id = @splat(1), .expires_ms = 5000, .ttl_now_ns = 1 })),
                    1 => try std.testing.expectError(error.ConnectionResetByPeer, Client.openGraphSql(parent, a, "rows", "", "", opts)),
                    else => try std.testing.expectError(error.ConnectionResetByPeer, Client.open(parent, a, "", "", opts)),
                }
                try std.testing.expectEqual(2, peer.calls);
                try std.testing.expect(peer.dispatched != 0 and peer.dispatched != parent.connection);
                try std.testing.expectEqual(peer.dispatched, peer.canceled);
            }
        }

        test "retained read client round trips owned snapshots and exact typed pages" {
            const Fixture = struct {
                registry_owner: *registry.Registry,
                capture_closed: usize = 0,
                cursor_closed: usize = 0,
                advances: usize = 0,
                fail_delivery: bool = false,
                lose_capture: bool = false,
                expire_page: ?*Client = null,
                check_statement_deadlines: bool = false,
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
                    if (self.check_statement_deadlines) {
                        const timeout = request.timeout_ms orelse return error.MissingDeadline;
                        switch (parsed.value.operation) {
                            .capture, .open, .range_proofs, .validate => {
                                try std.testing.expect(timeout > 0 and timeout <= 2000);
                                if (parsed.value.operation == .capture) try std.testing.expect(parsed.value.lease_ms <= 2000);
                                if (parsed.value.operation == .open) try std.testing.expect(parsed.value.lease_ms > 5000 and parsed.value.lease_ms <= 15_000);
                            },
                            .next => try std.testing.expect(timeout > 2000),
                            else => {},
                        }
                    }
                    const body = try rpc.execute(alloc, .{ .registry = self.registry_owner, .source = .{ .ptr = self, .route_fence = route, .remote_statement_fences_safe = true, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } } }, scope, "rows", parsed.value);
                    errdefer alloc.free(body);
                    if ((self.fail_delivery and parsed.value.operation == .next) or (self.lose_capture and parsed.value.operation == .capture)) return error.ConnectionResetByPeer;
                    if (self.expire_page) |client| client.deadline_ns = 0;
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

            fixture.fail_delivery = false;
            fixture.lose_capture = false;
            const other = (try Client.capture(alloc, executor, "http://peer", "rows", Fixture.route, 5, null)).?;
            defer other.deinit();
            const late = try other.open(alloc, "", "", .{ .relational_query = .{ .fields = &.{ "n", "j" } }, .sql_document_preimage = true, .include_content_hashes = true, .include_range_proofs = true });
            // Return a valid encoded page after the caller's deadline. The
            // page arena must unwind and this cursor must never advance again.
            var late_live = true;
            defer if (late_live) late.deinit();
            const raw = reads.RelationalReadView.Controlled.ownerFor(late, &Client.cursor_methods) orelse return error.TestUnexpectedResult;
            const expired: *Client = @ptrCast(@alignCast(raw));
            fixture.expire_page = expired;
            try std.testing.expectError(error.DeadlineExceeded, late.next(alloc, 1));
            fixture.expire_page = null;
            try std.testing.expectError(error.RetainedReadRestartRequired, late.next(alloc, 1));
            try std.testing.expectEqual(3, fixture.advances);
            late.deinit();
            late_live = false;
            try std.testing.expectEqual(2, fixture.cursor_closed);

            // Exercise the real owner and registry. Admission must bound
            // capture, open, proof and confirmation RPCs, while the cursor
            // survives the release and expiration of the mutation fence.
            fixture.check_statement_deadlines = true;
            const now = time.monotonicNs();
            const execution_ns = now +| 15 * std.time.ns_per_s;
            var statement_route = Fixture.route;
            statement_route.admission_deadline_ns = now +| 2 * std.time.ns_per_s;
            const statement = (try Client.captureStatement(alloc, executor, "http://peer", "rows", statement_route, 5, execution_ns)).?;
            var held = true;
            defer if (held) statement.deinit();
            const cursor = try statement.open(alloc, "", "", .{
                .relational_query = .{ .fields = &.{ "n", "j" } },
                .sql_document_preimage = true,
                .include_content_hashes = true,
                .include_range_proofs = true,
                .execution_deadline_ns = execution_ns +| 5 * std.time.ns_per_s,
            });
            defer cursor.deinit();
            const checked = try cursor.rangeProofs(alloc);
            defer alloc.free(checked);
            try statement.validate();
            statement.deinit();
            held = false;
            const owner = reads.RelationalReadView.Controlled.ownerFor(cursor, &Client.cursor_methods) orelse return error.TestUnexpectedResult;
            const child: *Client = @ptrCast(@alignCast(owner));
            try std.testing.expectEqual(execution_ns, child.deadline_ns);
            try std.testing.expectEqual(statement_route.admission_deadline_ns, child.sql_admission_deadline_ns);
            // Advance only the admission cut without sleeping or changing
            // the execution clock. The first page may still be delivered.
            child.sql_admission_deadline_ns = 0;
            var delivered = try cursor.next(alloc, 1);
            defer delivered.deinit();
            try std.testing.expectEqual(4, fixture.advances);
        }
    };
}
