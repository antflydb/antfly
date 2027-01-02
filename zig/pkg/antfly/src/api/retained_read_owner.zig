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

//! Transport-neutral owner operations. Ingress must derive Scope from current
//! authentication and routing authority on EVERY call. The lifetime registry
//! and its periodic expiry task must outlive every RPC task using this owner.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const registry_mod = @import("../storage/retained_read_registry.zig");
const reads = @import("antfly_local_sources").api_table_read_source;
const types = @import("antfly_local_sources").storage_db_types;
const metadata = @import("../metadata/api.zig");
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const time = @import("antfly_platform").time;

/// Stable owner lifetime with one bounded sweeper, never one timer per cursor.
/// Stop ingress and join in-flight RPCs before deinit; their borrows must have
/// returned before resources can be destroyed. Lost responses are reclaimed
/// without relying on another client request arriving.
pub const Runtime = struct {
    registry: registry_mod.Registry,
    tasks: std.Io.Group = .init,

    pub fn create(alloc: std.mem.Allocator, io: std.Io, incarnation: u128, capacity: usize, per_principal: usize, max_lease_ns: u64) !*Runtime {
        const self = try alloc.create(Runtime);
        errdefer alloc.destroy(self);
        self.* = .{ .registry = try registry_mod.Registry.init(alloc, io, incarnation, capacity, per_principal, max_lease_ns) };
        errdefer self.registry.deinit();
        try self.tasks.concurrent(io, maintain, .{self});
        return self;
    }

    pub fn deinit(self: *Runtime) void {
        const alloc = self.registry.alloc;
        self.tasks.cancel(self.registry.io);
        self.registry.deinit();
        alloc.destroy(self);
    }

    fn maintain(self: *Runtime) void {
        while (true) {
            self.registry.expire(time.monotonicNs(), 64);
            self.registry.io.sleep(.fromMilliseconds(10), .awake) catch return;
        }
    }
};

pub const Owner = struct {
    telemetry_statement_id: u128 = 0,
    registry: *registry_mod.Registry,
    source: reads.TableReadSource,

    const Capture = struct {
        alloc: std.mem.Allocator,
        published: bool = false,
        cancelled: std.atomic.Value(bool) = .init(false),
        fence: reads.StatementReadFence,
        ranked_only: bool,

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.fence.deinit();
            self.alloc.destroy(self);
        }
    };
    const Snapshot = struct {
        alloc: std.mem.Allocator,
        published: bool = false,
        cancelled: std.atomic.Value(bool) = .init(false),
        snapshot: @import("antfly_local_sources").storage_statement_read_fence.Snapshot,

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.snapshot.deinit();
            self.alloc.destroy(self);
        }
    };
    const Native = @import("antfly_local_sources").storage_statement_read_fence;
    const Query = @import("antfly_local_sources").api_query_contract;
    // Only resolved retrieval predicates cross the wire. Authorization,
    // cancellation and the rest of the prepared plan remain owner-local.
    pub const RankedScope = struct {
        filter_query_json: []const u8,
        exclusion_query_json: []const u8,
        doc_filter_bindings: @FieldType(types.SearchRequest, "doc_filter_bindings"),
        list_filters: @FieldType(types.SearchRequest, "list_filters"),
    };

    pub const UnitBatch = struct {
        offset: usize,
        expand: bool,
        keys: []const Native.RankedRead.UnitKey,
    };

    pub const UnitReply = struct {
        token: registry_mod.Token,
        read_revision: u64,
        target_revision: u64,
        batch: UnitBatch,
        rows: []const Native.RankedRead.UnitEvidence,
    };

    /// A scoped preparation borrows an exported fence and blocks execution
    /// until bind. A published one owns its short-lived capture.
    pub const RankedMode = enum { fenced, scoped, published };

    const Ranked = struct {
        alloc: std.mem.Allocator,
        budget: @import("antfly_local_sources").sql_memory_budget,
        published: bool = false,
        cancelled: std.atomic.Value(bool) = .init(false),
        table: []u8,
        body: []u8,
        query: Query.OwnedQueryRequest,
        read: ?Native.RankedRead = null,
        executing: bool = false,
        mode: RankedMode,
        scope_pending: bool,
        connection: u128,
        graph_keys_started: bool = false,
        unit_offset: ?usize = null,
        units_expanded: usize = 0,

        fn start(self: *@This()) !Native.RankedRead {
            if (self.scope_pending) return error.RetainedReadSequenceMismatch;
            const read = self.read orelse return error.RetainedReadSequenceMismatch;
            self.executing = true;
            return read;
        }

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.read) |read| read.deinit();
            const a = self.budget.allocator();
            self.query.deinit(a);
            a.free(self.body);
            a.free(self.table);
            self.alloc.destroy(self);
        }
    };

    pub const RankedRevision = struct {
        reserved: bool = false,
        schema_version: ?u32,
        read_revision: u64,
        target_revision: u64,
        identity_generation: u64,
        target_identity_generation: ?u64 = null,
        projection_ready: ?bool = null,
        range_digest: [32]u8,
        publication: ?[16]u8 = null,
        sequence_domain: ?[16]u8 = null,
        visibility_window: ?@import("antfly_local_sources").storage_statement_read_fence.timeline.Window = null,
    };

    fn ResourceType(comptime kind: registry_mod.Kind) type {
        return switch (kind) {
            .capture => Capture,
            .snapshot => Snapshot,
            .graph_snapshot => GraphSnapshot,
            .cursor => Cursor,
            .ranked => Ranked,
        };
    }

    // Reserve and exclusively borrow the owner's ordinary lease before
    // native work. A disconnect or expiry during a slow open can then
    // signal the worker and prevent publication of its late result.
    fn Admission(comptime kind: registry_mod.Kind) type {
        const T = ResourceType(kind);
        return struct {
            scope: registry_mod.Scope,
            token: registry_mod.Token,
            lease: registry_mod.Registry.Borrow,
            value: *T,

            fn begin(owner: Owner, scope: registry_mod.Scope, connection: u128, deadline: u64, initial: T) !@This() {
                const registry = owner.registry;
                const value = try registry.alloc.create(T);
                value.* = initial;
                const token = registry.insert(scope, connection, time.monotonicNs(), deadline, .{
                    .ptr = value,
                    .kind = kind,
                    .close = release,
                    .cancellation = &value.cancelled,
                }) catch |err| {
                    registry.alloc.destroy(value);
                    return err;
                };
                errdefer registry.close(token, scope) catch unreachable;
                // The slot could already have been revoked. Do not access
                // the allocation again until the borrow succeeds.
                const lease = try registry.borrow(token, scope, kind, time.monotonicNs());
                return .{ .scope = scope, .token = token, .lease = lease, .value = value };
            }

            fn publish(self: *@This()) !registry_mod.Token {
                try self.lease.validate(time.monotonicNs());
                self.value.published = true;
                return self.token;
            }

            fn deinit(self: *@This()) void {
                if (!self.value.published) self.lease.registry.?.close(self.token, self.scope) catch unreachable;
                self.lease.deinit();
            }

            fn release(raw: *anyopaque) void {
                const value: *T = @ptrCast(@alignCast(raw));
                // The producer still owns partially initialized fields and
                // unwinds them before dropping its construction borrow.
                if (value.published) return T.close(raw);
                value.alloc.destroy(value);
            }
        };
    }

    fn borrowIssued(self: Owner, token: registry_mod.Token, scope: registry_mod.Scope, comptime kind: registry_mod.Kind) !registry_mod.Registry.Borrow {
        var lease = try self.registry.borrow(token, scope, kind, time.monotonicNs());
        errdefer lease.deinit();
        // Only the producer may access a slot between insert and publish.
        if (lease.resource.close != &Admission(kind).release) return error.InvalidRetainedReadKind;
        const value: *ResourceType(kind) = @ptrCast(@alignCast(lease.resource.ptr));
        if (!value.published) return error.RetainedReadBusy;
        return lease;
    }

    // Keep the original borrow through serialization. Reopening a token here
    // could race another page, a scoped disconnect or the expiry sweep.
    // Only independent bytes cross this boundary. Transport owns them on
    // success and never runs while the registry mutex is held.
    fn admitPayload(alloc: std.mem.Allocator, lease: *const registry_mod.Registry.Borrow, encoded: []u8, ranked: ?Native.RankedRead) ![]u8 {
        errdefer alloc.free(encoded);
        if (ranked) |read| {
            try lease.validate(time.monotonicNs());
            try read.validate();
        }
        try lease.validate(time.monotonicNs());
        return encoded;
    }

    /// Parse before freezing any owner. Neither the HTTP body nor the
    /// short capture's controls are borrowed by the delayed query.
    pub fn prepareRanked(self: Owner, scope: registry_mod.Scope, connection: u128, table: []const u8, body: []const u8, deadline_ns: u64, mode: RankedMode) !registry_mod.Token {
        if (mode == .published) _ = try self.publishedPinRoute();
        if (table.len == 0 or body.len == 0 or body.len > 4 << 20) return error.InvalidRetainedReadQuery;
        const alloc = self.registry.alloc;
        var admission = try Admission(.ranked).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .budget = .{ .backing = alloc, .limit = 16 << 20 }, .table = undefined, .body = undefined, .query = undefined, .mode = mode, .scope_pending = mode == .scoped, .connection = connection });
        defer admission.deinit();
        const value = admission.value;
        const a = value.budget.allocator();
        value.table = try a.dupe(u8, table);
        errdefer a.free(value.table);
        value.body = try a.dupe(u8, body);
        errdefer a.free(value.body);
        value.query = try Query.parseQueryRequestWithDeadline(a, null, value.table, value.body, deadline_ns);
        errdefer value.query.deinit(a);
        value.query.req.cancellation = CancellationToken.fromAtomic(&value.cancelled);
        return admission.publish();
    }

    pub fn pinRanked(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, capture_token: registry_mod.Token, mode: RankedMode) !RankedRevision {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (value.read != null or value.mode != mode or mode == .published) return error.RetainedReadSequenceMismatch;
        return self.pinWithCapture(scope, &lease, value, capture_token, null);
    }

    // Check at prepare and again at pin. A handoff may change the route
    // while the caller is admitting the other groups.
    pub fn publishedPinRoute(self: Owner) !metadata.CatalogRouteFence {
        if (!self.source.remote_statement_fences_safe) return error.SqlStatementSnapshotRequired;
        const route = self.source.route_fence orelse return error.CatalogRouteFenceRequired;
        if (!self.source.remote_published_prefix or route.route.execution != .replicated) return error.InvalidRetainedReadQuery;
        if (route.statement_timeline == null) return error.CatalogGenerationChanged;
        return route;
    }

    // Only the immutable reader can outlive this call, even on a lost reply.
    pub fn pinPublished(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, connection: u128, deadline: u64) !RankedRevision {
        const route = try self.publishedPinRoute();
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (value.connection != connection) return error.RetainedReadScopeChanged;
        if (value.read != null or value.mode != .published) return error.RetainedReadSequenceMismatch;
        const short = try self.captureMode(scope, connection, route, value.table, deadline, .published) orelse return error.Backpressured;
        return self.pinWithCapture(scope, &lease, value, short, deadline);
    }

    fn pinWithCapture(self: Owner, scope: registry_mod.Scope, lease: *const registry_mod.Registry.Borrow, value: *Ranked, capture_token: registry_mod.Token, published_deadline: ?u64) !RankedRevision {
        // Only the single-RPC published path owns its short capture. An
        // overlapping physical cut still belongs to the caller and must
        // keep its original validation and release order.
        const retained = acquire: {
            defer if (published_deadline != null) self.registry.close(capture_token, scope) catch {};
            var short = try self.borrowIssued(capture_token, scope, .capture);
            defer short.deinit();
            const captured: *Capture = @ptrCast(@alignCast(short.resource.ptr));
            // Only pinPublished acquires its own short fence in this RPC.
            // The owner already checked the route and the completed prefix
            // at capture. Check the short lease here and revalidate authority
            // on the retained reader after both storage gates are released.
            // Externally supplied fences still require both full checks.
            if (published_deadline != null) {
                if (!captured.ranked_only) return error.InvalidRetainedReadQuery;
                try short.validate(time.monotonicNs());
            } else try captured.fence.validate();
            // The ranked lease outlives capture. Charge its reader allocations
            // to the same stable budget as the immutable request it borrows.
            const pinned = captured.fence.captureRanked(value.budget.allocator(), .{ .table = value.table, .table_id = scope.table_id, .schema_version = if (scope.schema_version == 0) null else scope.schema_version, .request = value.query.req }) catch |err| {
                if (err == error.OutOfMemory and value.budget.allocationFailureIsLocal()) return error.RetainedReadAdmissionExceeded;
                return err;
            };
            errdefer pinned.deinit();
            if (scope.schema_version != 0 and pinned.schema_version != scope.schema_version) return error.SchemaVersionChanged;
            if (pinned.read_revision > pinned.target_revision or (pinned.read_revision < pinned.target_revision and pinned.publication == null)) return error.CatalogGenerationChanged;
            if (published_deadline != null) {
                const route = self.source.route_fence orelse return error.CatalogRouteFenceRequired;
                const timeline = route.statement_timeline orelse return error.CatalogGenerationChanged;
                const window = pinned.visibility_window orelse return error.CatalogGenerationChanged;
                if (!std.meta.eql(window.lineage, timeline.lineage)) return error.CatalogGenerationChanged;
            }
            const after_release = published_deadline != null and pinned.vtable.validate_admission != null;
            if (!after_release) try captured.fence.validate();
            try short.validate(time.monotonicNs());
            break :acquire .{ .reader = pinned, .after_release = after_release };
        };
        const read = retained.reader;
        errdefer read.deinit();
        // Retry only the occupied prefix check through the same native
        // admission as a local read. The independent ranked lease owns
        // cancellation and the original immutable root throughout.
        if (published_deadline) |deadline| {
            // A provider without retained admission just certified the full
            // frozen cut. Check its reader's current policy before handoff.
            if (retained.after_release) try read.validateAdmission(deadline, false) else try read.validate();
        }
        try validatePin(lease, published_deadline, time.monotonicNs());
        value.read = read;
        return .{ .reserved = read.reserved, .schema_version = read.schema_version, .read_revision = read.read_revision, .target_revision = read.target_revision, .identity_generation = read.identity_generation, .target_identity_generation = read.target_identity_generation, .projection_ready = read.projection_ready, .publication = read.publication, .sequence_domain = read.sequence_domain, .visibility_window = read.visibility_window, .range_digest = read.range_digest };
    }

    // Published admission can finish after releasing the shorter capture
    // lease. Its operation deadline still applies to the handoff, even if
    // the prepared ranked lease has time left.
    fn validatePin(lease: *const registry_mod.Registry.Borrow, until: ?u64, now: u64) !void {
        try lease.validate(now);
        if (until) |deadline| if (now >= deadline) return error.DeadlineExceeded;
    }

    pub fn alignRanked(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token) !?RankedRevision {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (value.executing or value.graph_keys_started or value.read == null) return error.RetainedReadSequenceMismatch;
        const read = &value.read.?;
        try read.validate();
        const aligned = try read.alignReserved();
        try read.validate();
        try lease.validate(time.monotonicNs());
        if (!aligned) return null;
        return .{ .schema_version = read.schema_version, .read_revision = read.read_revision, .target_revision = read.target_revision, .identity_generation = read.identity_generation, .target_identity_generation = read.target_identity_generation, .projection_ready = read.projection_ready, .publication = read.publication, .sequence_domain = read.sequence_domain, .visibility_window = read.visibility_window, .range_digest = read.range_digest };
    }

    pub const Placement = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.Placement;

    pub fn rankedPlacement(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token) !?Placement {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        // Placement is immutable and can also be attested at final handoff.
        const read = value.read orelse return error.RetainedReadSequenceMismatch;
        const result = try read.retainedPlacement();
        try lease.validate(time.monotonicNs());
        return result;
    }

    pub fn validateRanked(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token) !void {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        const read = value.read orelse return error.RetainedReadSequenceMismatch;
        if (!value.scope_pending) value.executing = true;
        try read.validate();
        try lease.validate(time.monotonicNs());
    }

    pub fn validateGraphKeys(keys: []const []const u8) !void {
        if (keys.len == 0 or keys.len > 256) return error.InvalidRetainedReadQuery;
        var remaining: usize = 256 * 1024;
        for (keys) |key| {
            if (key.len == 0 or key.len > remaining) return error.InvalidRetainedReadQuery;
            remaining -= key.len;
        }
    }

    pub fn authorizeRankedGraphKeys(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, connection: u128, a: std.mem.Allocator, keys: []const []const u8) ![]u8 {
        try validateGraphKeys(keys);
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (connection == 0 or value.connection != connection) return error.RetainedReadScopeChanged;
        if (!value.scope_pending or value.executing or value.read == null) return error.RetainedReadSequenceMismatch;
        // Every subsequent batch and the eventual bind must use this exact
        // alignment. A failed authorization leaves the pin unusable.
        value.graph_keys_started = true;
        errdefer value.executing = true;
        const read = value.read.?;
        try read.validate();
        const encoded = blk: {
            const allowed = try read.authorizeGraphKeys(a, keys);
            defer a.free(allowed);
            if (allowed.len != keys.len) return error.InvalidRetainedReadResponse;
            try read.validate();
            try lease.validate(time.monotonicNs());
            const decisions = @import("retained_read_rpc.zig").GraphDecisions{ .token = token, .allowed = allowed };
            break :blk try std.json.Stringify.valueAlloc(a, decisions, .{});
        };
        return admitPayload(a, &lease, encoded, read);
    }

    pub fn bindRankedScope(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, resolved: RankedScope) !void {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (!value.scope_pending or value.executing or value.read == null) return error.RetainedReadSequenceMismatch;
        const read = &value.read.?;
        // Consume the attempt before invoking native code. On error the
        // still-pending pin cannot execute, rebind or change its alignment.
        value.executing = true;
        try read.validate();
        try read.bindScope(.{
            .filter_query_json = resolved.filter_query_json,
            .exclusion_query_json = resolved.exclusion_query_json,
            .doc_filter_bindings = resolved.doc_filter_bindings,
            .list_filters = resolved.list_filters,
        });
        try read.validate();
        try lease.validate(time.monotonicNs());
        value.scope_pending = false;
    }

    pub fn rankedStats(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, a: std.mem.Allocator, component: usize) ![]u8 {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        const read = try value.start();
        const field = try read.componentField(component);
        const stats = try read.componentStats(a, component);
        defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(a, stats);
        const encoded = try std.json.Stringify.valueAlloc(a, .{ .field = field, .stats = stats }, .{});
        return admitPayload(a, &lease, encoded, read);
    }

    pub fn rankedTemporal(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, a: std.mem.Allocator, shards: ?[]const u8) ![]u8 {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        const read = try value.start();
        const encoded = try read.temporalReduceTraced(a, shards, .{ .statement_id = self.telemetry_statement_id, .shard = scope.group_id });
        return admitPayload(a, &lease, encoded, read);
    }

    pub fn rankedBackground(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, a: std.mem.Allocator, candidates: ?[]const u8) ![]u8 {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        const read = try value.start();
        const encoded = try read.backgroundCounts(a, candidates);
        return admitPayload(a, &lease, encoded, read);
    }

    fn reductionFields(a: std.mem.Allocator, fields: *std.StringArrayHashMapUnmanaged(void), requests: anytype) error{OutOfMemory}!void {
        for (requests) |request| {
            if (request.field.len != 0) try fields.put(a, request.field, {});
            for (request.fields) |field| if (field.len != 0) {
                try fields.put(a, field, {});
            };
            try reductionFields(a, fields, request.aggregations);
        }
    }

    // A different shard can own the published member. Only the authenticated
    // coordinator sees all scored prefixes and supplies the winning keys.
    // Keep scope, projection, controls and the immutable pin from preparation.
    pub fn rankedUnits(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, connection: u128, a: std.mem.Allocator, lists: []const Native.RankedRead.Stats, batch: UnitBatch) ![]u8 {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        if (connection == 0 or connection != value.connection) return error.RetainedReadScopeChanged;
        const req = value.query.req;
        if (lists.len != @intFromBool(req.dense_queries.len == 0)) return error.InvalidRetainedReadQuery;
        if (value.unit_offset != batch.offset or req.hierarchy_group_level != .unit) return error.RetainedReadSequenceMismatch;
        const page = @min(req.limit, types.max_canonical_hierarchy_total_matches);
        const domain: usize = if (req.aggregations_json.len == 0) 0 else types.max_canonical_hierarchy_total_matches;
        if (batch.keys.len == 0 or batch.keys.len > (domain + page) -| batch.offset or
            (batch.expand and (!req.hierarchy_grouped_matches or batch.keys.len > page -| value.units_expanded)))
            return error.InvalidRetainedReadQuery;
        const read = try value.start();
        // A failed or lost batch must never authorize a retry or a new search.
        value.unit_offset = std.math.maxInt(usize);
        try read.validate();
        const rows = try read.resolveUnits(a, lists, batch.keys, batch.expand);
        defer Native.RankedRead.freeUnits(a, rows);
        try lease.validate(time.monotonicNs());
        const result = try std.json.Stringify.valueAlloc(a, UnitReply{
            .token = token,
            .read_revision = read.read_revision,
            .target_revision = read.target_revision,
            .batch = batch,
            .rows = rows,
        }, .{});
        const payload = try admitPayload(a, &lease, result, read);
        value.unit_offset = batch.offset + batch.keys.len;
        if (batch.expand) value.units_expanded += batch.keys.len;
        return payload;
    }

    pub fn rankedSearch(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, a: std.mem.Allocator, lists: []const Native.RankedRead.Stats) ![]u8 {
        var lease = try self.borrowIssued(token, scope, .ranked);
        defer lease.deinit();
        const value: *Ranked = @ptrCast(@alignCast(lease.resource.ptr));
        const read = try value.start();
        if (value.unit_offset != null) return error.RetainedReadSequenceMismatch;
        var page = try read.search(a, lists);
        defer page.deinit();
        // A disconnect during search revokes the lease and cancels the
        // encoder. Report the lease failure before serializing any hits.
        try lease.validate(time.monotonicNs());
        const req = value.query.req;
        var wire = if (lists.len == 0 and req.dense_queries.len == 0 and req.limit == 0 and req.aggregations_json.len != 0)
            @import("antfly_local_sources").api_aggregation_plan.statementScanPage(req)
        else
            req;
        var projection = std.heap.ArenaAllocator.init(a);
        defer projection.deinit();
        if (req.hierarchy_group_level == .unit) {
            // Selection carries only a private fingerprint, including when
            // the final page is ID-only. Never project or reduce it as a row.
            wire.defer_hierarchy_child_hydration = true;
            wire.include_stored = true;
            wire.field_projection_json = "";
            wire.aggregations_json = "";
        } else if (req.hierarchy_grouped_matches and req.aggregations_json.len != 0) {
            // The reducer also needs fields outside the public projection.
            // Keep large unrelated source and child fields off the wire.
            const scratch = projection.allocator();
            var fields: std.StringArrayHashMapUnmanaged(void) = .empty;
            for (req.fields) |field| try fields.put(scratch, field, {});
            try reductionFields(scratch, &fields, try Query.parseAggregationRequestsJson(scratch, req.aggregations_json));
            wire.fields = fields.keys();
            wire.include_all_fields = false;
            wire.include_stored = true;
        }
        const encoded = try Query.encodeQueryResponses(a, value.table, wire, .{}, page);
        const payload = try admitPayload(a, &lease, encoded.json, read);
        if (req.hierarchy_group_level == .unit) value.unit_offset = 0;
        return payload;
    }

    const GraphSnapshot = struct {
        alloc: std.mem.Allocator,
        published: bool = false,
        cancelled: std.atomic.Value(bool) = .init(false),
        read: @import("antfly_local_sources").storage_statement_read_fence.GraphRead,
        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.read.deinit();
            self.alloc.destroy(self);
        }
    };

    const Cursor = struct {
        alloc: std.mem.Allocator,
        published: bool = false,
        cancelled: std.atomic.Value(bool) = .init(false),
        view: reads.RelationalReadView,
        next_sequence: u64 = 0,

        fn close(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.view.deinit();
            self.alloc.destroy(self);
        }
    };

    /// Coordinator must finish read-index admission on ALL participants before
    /// capturing any owner. This operation intentionally requests .stale only
    /// to avoid running another barrier while earlier captures freeze apply.
    pub fn capture(self: Owner, scope: registry_mod.Scope, connection: u128, route: metadata.CatalogRouteFence, table: []const u8, deadline_ns: u64) !?registry_mod.Token {
        return self.captureFor(scope, connection, route, table, deadline_ns, false);
    }

    pub fn captureFor(self: Owner, scope: registry_mod.Scope, connection: u128, route: metadata.CatalogRouteFence, table: []const u8, deadline_ns: u64, ranked_only: bool) !?registry_mod.Token {
        return self.captureMode(scope, connection, route, table, deadline_ns, if (ranked_only) .ranked else .primary);
    }

    fn captureMode(self: Owner, scope: registry_mod.Scope, connection: u128, route: metadata.CatalogRouteFence, table: []const u8, deadline_ns: u64, mode: enum { primary, ranked, published }) !?registry_mod.Token {
        const ranked_only = mode != .primary;
        if (scope.table_id != route.table_id or scope.group_id != route.route.group_id or scope.topology_revision != route.topology_epoch) return error.RetainedReadScopeChanged;
        const alloc = self.registry.alloc;
        if (mode == .ranked and route.statement_timeline == null) return error.CatalogGenerationChanged;
        var admission = try Admission(.capture).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .fence = undefined, .ranked_only = ranked_only });
        defer admission.deinit();
        const owned = admission.value;
        var source = self.source;
        source.route_fence = route;
        // No request-stack callback or borrowed request Io survives this call.
        source.route_fence.?.admission_cancellation = CancellationToken.fromAtomic(&owned.cancelled);
        source.route_fence.?.admission_deadline_ns = deadline_ns;
        source.route_fence.?.admission_deadline_io = null;
        const opts = types.ScanOptions{
            .ranked_fence_only = ranked_only,
            .published_statement = mode == .published,
            .execution_deadline_ns = deadline_ns,
            .cancellation = CancellationToken.fromAtomic(&owned.cancelled),
        };
        // Initial owner loss is local scheduling information. Keep the
        // existing retryable admission result across the wire.
        owned.fence = (source.tryStatementReadFenceGroupLocal(alloc, scope.group_id, table, opts, .stale) catch |err| switch (err) {
            error.PublishedOwnerDisplaced => return if (mode == .published) err else error.ReadUnavailable,
            else => return err,
        }) orelse return null;
        errdefer owned.fence.deinit();
        return try admission.publish();
    }

    pub fn validateCapture(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token) !void {
        var borrow = try self.borrowIssued(token, scope, .capture);
        defer borrow.deinit();
        const capture_value: *Capture = @ptrCast(@alignCast(borrow.resource.ptr));
        try capture_value.fence.validate();
        try borrow.validate(time.monotonicNs());
    }

    /// Convert a short mutation fence into an independently leased immutable
    /// owner cut. The coordinator captures every owner while all fences are
    /// held, validates the cohort, then releases the fences before row work.
    pub fn captureSnapshot(self: Owner, scope: registry_mod.Scope, capture_token: registry_mod.Token, connection: u128, deadline_ns: u64) !registry_mod.Token {
        return self.captureSnapshotWithIndexes(scope, capture_token, connection, deadline_ns, .{});
    }
    pub fn captureSnapshotWithIndexes(self: Owner, scope: registry_mod.Scope, capture_token: registry_mod.Token, connection: u128, deadline_ns: u64, indexes: types.StatementIndexes) !registry_mod.Token {
        if (indexes.graphs.len > 64) return error.InvalidRetainedReadQuery;
        var borrow = try self.borrowIssued(capture_token, scope, .capture);
        defer borrow.deinit();
        const capture_value: *Capture = @ptrCast(@alignCast(borrow.resource.ptr));
        if (capture_value.ranked_only) return error.InvalidRetainedReadQuery;
        const alloc = self.registry.alloc;
        var admission = try Admission(.snapshot).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .snapshot = undefined });
        defer admission.deinit();
        const owned = admission.value;
        owned.snapshot = try capture_value.fence.captureSnapshotWithIndexes(alloc, indexes);
        errdefer owned.snapshot.deinit();
        try capture_value.fence.validate();
        try borrow.validate(time.monotonicNs());
        return try admission.publish();
    }

    pub fn captureGraph(self: Owner, scope: registry_mod.Scope, capture_token: registry_mod.Token, connection: u128, input: @import("antfly_local_sources").storage_statement_read_fence.GraphInput, deadline_ns: u64) !registry_mod.Token {
        if (input.table_id != scope.table_id) return error.RetainedReadScopeChanged;
        var borrow = try self.borrowIssued(capture_token, scope, .capture);
        defer borrow.deinit();
        const captured: *Capture = @ptrCast(@alignCast(borrow.resource.ptr));
        if (captured.ranked_only) return error.InvalidRetainedReadQuery;
        if (!captured.fence.graph_finalizes_validation) try captured.fence.validate();
        var admission = try Admission(.graph_snapshot).begin(self, scope, connection, deadline_ns, .{ .alloc = self.registry.alloc, .read = undefined });
        defer admission.deinit();
        const graph = admission.value;
        graph.read = try captured.fence.captureGraph(self.registry.alloc, input);
        errdefer graph.read.deinit();
        if (!captured.fence.graph_finalizes_validation) try captured.fence.validate();
        try borrow.validate(time.monotonicNs());
        return admission.publish();
    }
    pub fn invokeGraph(self: Owner, scope: registry_mod.Scope, token: registry_mod.Token, alloc: std.mem.Allocator, body: []const u8) ![]u8 {
        var borrow = try self.borrowIssued(token, scope, .graph_snapshot);
        defer borrow.deinit();
        const graph: *GraphSnapshot = @ptrCast(@alignCast(borrow.resource.ptr));
        try borrow.validate(time.monotonicNs());
        // The short acquisition fence may already have been released. Only
        // the independently leased graph can signal this in-flight call.
        const payload = graph.read.invokeWithCancellation(alloc, body, .fromAtomic(&graph.cancelled)) catch |err| {
            // Preserve the registry's expiry result for a scoped disconnect
            // without masking a decisive policy rejection from the owner.
            if (!@import("antfly_local_sources").api_query_response.permissionFailure(err)) try borrow.validate(time.monotonicNs());
            return err;
        };
        return admitPayload(alloc, &borrow, payload, null);
    }

    /// Snapshot gets a separate owned cancellation capsule: releasing the
    /// short mutation capture must not cancel its long-lived paging cursors.
    pub const Opened = struct { token: registry_mod.Token, text_filter_digest: ?[32]u8, required_indexes_digest: ?[32]u8 };
    pub fn open(self: Owner, scope: registry_mod.Scope, capture_token: registry_mod.Token, connection: u128, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !registry_mod.Token {
        return (try self.openQualified(scope, capture_token, connection, from, to, input, deadline_ns)).token;
    }
    pub fn openQualified(self: Owner, scope: registry_mod.Scope, capture_token: registry_mod.Token, connection: u128, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !Opened {
        var borrow = try self.borrowIssued(capture_token, scope, .capture);
        defer borrow.deinit();
        const capture_value: *Capture = @ptrCast(@alignCast(borrow.resource.ptr));
        if (capture_value.ranked_only) return error.InvalidRetainedReadQuery;
        const alloc = self.registry.alloc;
        var admission = try Admission(.cursor).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .view = undefined });
        defer admission.deinit();
        const owned = admission.value;
        var opts = input;
        var parsed: ?std.json.Parsed(types.RelationalRowQuery) = null;
        defer if (parsed) |*value| value.deinit();
        var query = input.relational_query orelse blk: {
            parsed = try record_reader.parseFromSlice(types.RelationalRowQuery, alloc, input.relational_query_json, .{ .allocate = .alloc_always, .parse_numbers = false });
            break :blk parsed.?.value;
        };
        if (query.schema_version) |version| if (version != scope.schema_version) return error.RetainedReadScopeChanged;
        query.schema_version = scope.schema_version;
        opts.relational_query = query;
        opts.columnar_stats = null;
        opts.cancellation = CancellationToken.fromAtomic(&owned.cancelled);
        opts.execution_deadline_ns = deadline_ns;
        owned.view = try capture_value.fence.open(alloc, from, to, opts);
        errdefer owned.view.deinit();
        // open() validates local ownership while pinning; the coordinator does
        // one final quorum validation per capture after ALL aliases are open.
        // Repeating quorum rounds per alias would inflate the apply-lock hold.
        try borrow.validate(time.monotonicNs());
        if (query.text_filter) |text| {
            const expected = text.digest();
            if (owned.view.text_filter_digest == null or !std.mem.eql(u8, &expected, &owned.view.text_filter_digest.?)) return error.UnsupportedSqlExecution;
        } else if (query.tenant_vector) |vector| {
            if (!std.meta.eql(owned.view.text_filter_digest, @as(?[32]u8, vector.digest()))) return error.UnsupportedSqlExecution;
        }
        try types.sql_view_index_requirements.requireDigest(input.required_sql_indexes, owned.view.required_indexes_digest);
        const token = try admission.publish();
        return .{ .token = token, .text_filter_digest = owned.view.text_filter_digest, .required_indexes_digest = owned.view.required_indexes_digest };
    }

    pub fn graphPage(self: Owner, alloc: std.mem.Allocator, scope: registry_mod.Scope, token: registry_mod.Token, request: Native.RetainedGraphRead.Request) ![]u8 {
        var borrow = try self.borrowIssued(token, scope, .snapshot);
        defer borrow.deinit();
        const retained: *Snapshot = @ptrCast(@alignCast(borrow.resource.ptr));
        var input = request;
        input.cancellation = CancellationToken.fromAtomic(&retained.cancelled);
        const encoded = blk: {
            var page = try retained.snapshot.graphPage(alloc, input);
            defer page.deinit(alloc);
            try borrow.validate(time.monotonicNs());
            break :blk try @import("retained_read_rpc.zig").encode(alloc, .{ .graph_page = page });
        };
        return admitPayload(alloc, &borrow, encoded, null);
    }

    pub fn openFrozen(self: Owner, scope: registry_mod.Scope, connection: u128, table: []const u8, binding: reads.FrozenBinding, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !registry_mod.Token {
        const route = self.source.route_fence orelse return error.CatalogRouteFenceRequired;
        if (connection == 0 or scope.table_id != route.table_id or scope.group_id != route.route.group_id or scope.topology_revision != route.topology_epoch or
            binding.namespace.table_id != scope.table_id or binding.namespace.shard_id != route.route.identity_namespace.shard_id or
            binding.namespace.range_id != route.route.identity_namespace.range_id)
            return error.RetainedReadScopeChanged;
        var query = input.relational_query orelse return error.InvalidRetainedReadQuery;
        if (query.schema_version) |version| if (version != scope.schema_version) return error.RetainedReadScopeChanged;
        if (query.index != null or query.auto_index or query.text_filter != null or input.include_range_proofs or input.required_sql_indexes.len != 0) return error.InvalidRetainedReadQuery;
        query.schema_version = scope.schema_version;
        const alloc = self.registry.alloc;
        var admission = try Admission(.cursor).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .view = undefined });
        defer admission.deinit();
        const cursor = admission.value;
        var opts = input;
        opts.relational_query = query;
        opts.columnar_stats = null;
        opts.cancellation = CancellationToken.fromAtomic(&cursor.cancelled);
        opts.execution_deadline_ns = deadline_ns;
        cursor.view = try self.source.openFrozenRelationalReadGroupLocal(alloc, table, binding, from, to, opts);
        errdefer cursor.view.deinit();
        return admission.publish();
    }

    pub fn openSnapshot(self: Owner, scope: registry_mod.Scope, snapshot_token: registry_mod.Token, connection: u128, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !registry_mod.Token {
        return (try self.openSnapshotQualified(scope, snapshot_token, connection, from, to, input, deadline_ns)).token;
    }

    pub fn openSnapshotQualified(self: Owner, scope: registry_mod.Scope, snapshot_token: registry_mod.Token, connection: u128, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !Opened {
        var borrow = try self.borrowIssued(snapshot_token, scope, .snapshot);
        defer borrow.deinit();
        const retained: *Snapshot = @ptrCast(@alignCast(borrow.resource.ptr));
        const alloc = self.registry.alloc;
        var admission = try Admission(.cursor).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .view = undefined });
        defer admission.deinit();
        const owned = admission.value;
        var opts = input;
        var parsed: ?std.json.Parsed(types.RelationalRowQuery) = null;
        defer if (parsed) |*value| value.deinit();
        var query = input.relational_query orelse blk: {
            parsed = try record_reader.parseFromSlice(types.RelationalRowQuery, alloc, input.relational_query_json, .{ .allocate = .alloc_always, .parse_numbers = false });
            break :blk parsed.?.value;
        };
        if (query.tenant_vector != null) return error.UnsupportedSqlExecution;
        if (query.text_filter) |text| if (text.format != .statement_pattern) return error.UnsupportedSqlExecution;
        if (query.schema_version) |version| if (version != scope.schema_version) return error.RetainedReadScopeChanged;
        if (query.index != null or query.auto_index) return error.SqlStatementSnapshotRequired;
        query.schema_version = scope.schema_version;
        opts.relational_query = query;
        opts.columnar_stats = null;
        opts.cancellation = CancellationToken.fromAtomic(&owned.cancelled);
        opts.execution_deadline_ns = deadline_ns;
        owned.view = try retained.snapshot.open(alloc, from, to, opts);
        errdefer owned.view.deinit();
        if (query.text_filter) |text| {
            if (!std.meta.eql(owned.view.text_filter_digest, @as(?[32]u8, text.digest()))) return error.UnsupportedSqlExecution;
        }
        try borrow.validate(time.monotonicNs());
        return .{ .token = try admission.publish(), .text_filter_digest = owned.view.text_filter_digest, .required_indexes_digest = owned.view.required_indexes_digest };
    }

    pub fn openGraph(self: Owner, scope: registry_mod.Scope, snapshot_token: registry_mod.Token, connection: u128, table: []const u8, from: []const u8, to: []const u8, input: types.ScanOptions, deadline_ns: u64) !registry_mod.Token {
        var borrow = try self.borrowIssued(snapshot_token, scope, .graph_snapshot);
        defer borrow.deinit();
        const retained: *GraphSnapshot = @ptrCast(@alignCast(borrow.resource.ptr));
        const alloc = self.registry.alloc;
        var admission = try Admission(.cursor).begin(self, scope, connection, deadline_ns, .{ .alloc = alloc, .view = undefined });
        defer admission.deinit();
        const owned = admission.value;
        var opts = input;
        var parsed: ?std.json.Parsed(types.RelationalRowQuery) = null;
        defer if (parsed) |*value| value.deinit();
        var query = input.relational_query orelse blk: {
            parsed = try record_reader.parseFromSlice(types.RelationalRowQuery, alloc, input.relational_query_json, .{ .allocate = .alloc_always, .parse_numbers = false });
            break :blk parsed.?.value;
        };
        if (query.schema_version) |version| if (version != scope.schema_version) return error.RetainedReadScopeChanged;
        if (query.index != null or query.auto_index) return error.SqlStatementSnapshotRequired;
        query.schema_version = scope.schema_version;
        opts.relational_query = query;
        opts.columnar_stats = null;
        opts.cancellation = CancellationToken.fromAtomic(&owned.cancelled);
        opts.execution_deadline_ns = deadline_ns;
        owned.view = try retained.read.openSql(alloc, table, from, to, opts);
        errdefer owned.view.deinit();
        try borrow.validate(time.monotonicNs());
        return try admission.publish();
    }

    /// Sequence fencing prevents a retransmitted request from silently skipping
    /// a page. Response loss currently requires restarting the statement, not
    /// blindly replaying this stateful RPC against an advanced native cursor.
    pub fn next(self: Owner, alloc: std.mem.Allocator, scope: registry_mod.Scope, token: registry_mod.Token, sequence: u64, limit: u32) ![]u8 {
        if (limit == 0 or limit > 4096) return error.InvalidRetainedReadPageLimit;
        var borrow = try self.borrowIssued(token, scope, .cursor);
        defer borrow.deinit();
        const cursor: *Cursor = @ptrCast(@alignCast(borrow.resource.ptr));
        if (sequence != cursor.next_sequence) return error.RetainedReadSequenceMismatch;
        // A failed read or encoding may have advanced the native cursor.
        // Keep the physical borrow until its page and decoder are finished.
        errdefer self.registry.close(token, scope) catch {};
        const next_sequence = std.math.add(u64, cursor.next_sequence, 1) catch return error.RetainedReadSequenceExhausted;
        const encoded = blk: {
            var page = try cursor.view.next(alloc, limit);
            defer page.deinit();
            try borrow.validate(time.monotonicNs());
            // Native snapshots preserve the captured schema, never silently switch
            // decoder identity if publication raced the original capture.
            for (page.rows) |row| if (row.schema_version != scope.schema_version) return error.RetainedReadScopeChanged;
            break :blk try @import("retained_read_page.zig").encode(alloc, sequence, page.rows, page.after);
        };
        const result = try admitPayload(alloc, &borrow, encoded, null);
        cursor.next_sequence = next_sequence;
        return result;
    }

    pub fn rangeProofs(self: Owner, alloc: std.mem.Allocator, scope: registry_mod.Scope, token: registry_mod.Token) ![]u8 {
        var borrow = try self.borrowIssued(token, scope, .cursor);
        defer borrow.deinit();
        const cursor: *Cursor = @ptrCast(@alignCast(borrow.resource.ptr));
        const encoded = blk: {
            const proofs = try cursor.view.rangeProofs(alloc);
            defer alloc.free(proofs);
            try borrow.validate(time.monotonicNs());
            break :blk try @import("retained_read_rpc.zig").encode(alloc, .{ .range_proofs = proofs });
        };
        return admitPayload(alloc, &borrow, encoded, null);
    }

    pub fn normalize(self: Owner, alloc: std.mem.Allocator, scope: registry_mod.Scope, token: registry_mod.Token, writes: []const types.BatchWrite) ![]u8 {
        if (writes.len > 4096) return error.InvalidRetainedReadQuery;
        var borrow = try self.borrowIssued(token, scope, .cursor);
        defer borrow.deinit();
        const cursor: *Cursor = @ptrCast(@alignCast(borrow.resource.ptr));
        const encoded = blk: {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const normalized = try cursor.view.normalize(arena.allocator(), writes);
            try borrow.validate(time.monotonicNs());
            break :blk try @import("retained_read_rpc.zig").encode(alloc, .{ .writes = normalized });
        };
        return admitPayload(alloc, &borrow, encoded, null);
    }
};

const DeliveryProbe = struct {
    const t = std.testing;
    const a = t.allocator;
    const Stage = enum { materialize, encode, authorized, change_policy };

    scope: registry_mod.Scope,
    registry: *registry_mod.Registry,
    connection: u128,
    readers: ?*std.atomic.Value(usize) = null,
    stage: Stage,
    policy_changed: ?*bool = null,
    view: ?reads.RelationalReadView = null,
    materialized: bool = false,
    encoding: bool = false,
    held_on_cancel: usize = 0,
    closes: usize = 0,
    closed_during_cancel: bool = false,

    fn disconnect(self: *@This()) void {
        self.registry.disconnectScoped(self.scope, self.connection);
        self.closed_during_cancel = self.closes != 0;
        if (self.readers) |readers| self.held_on_cancel = readers.load(.acquire);
    }

    fn next(raw: *anyopaque, alloc: std.mem.Allocator, limit: u32) !reads.RelationalReadView.Page {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var page = try self.view.?.next(alloc, limit);
        errdefer page.deinit();
        try t.expectEqual(1, page.rows.len);
        try t.expectEqualStrings("before", (try page.rows[0].cell("body")).value.string);
        self.materialized = true;
        if (self.stage == .materialize) self.disconnect();
        return page;
    }

    fn proofs(raw: *anyopaque, alloc: std.mem.Allocator) ![]@import("antfly_local_sources").storage_range_protection.Proof {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const result = try alloc.alloc(@import("antfly_local_sources").storage_range_protection.Proof, 0);
        self.materialized = true;
        return result;
    }

    fn normalize(raw: *anyopaque, alloc: std.mem.Allocator, writes: []const types.BatchWrite) ![]types.BatchWrite {
        const self: *@This() = @ptrCast(@alignCast(raw));
        const result = try alloc.dupe(types.BatchWrite, writes);
        self.materialized = true;
        return result;
    }

    fn graphPage(raw: *anyopaque, _: std.mem.Allocator, request: Owner.Native.RetainedGraphRead.Request) !Owner.Native.RetainedGraphRead.Page {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try request.check();
        self.materialized = true;
        return .{
            .proof = .{ .source_sequence = 1, .source_graph_sequence = 1, .applied_sequence = 1, .config_hash = 1, .graph_generation = 1, .reverse_generation = 1, .owner_generation = 1, .ownership_fingerprint = 1, .ttl_read_at_ns = 1 },
            .page = .{ .edges = &.{} },
        };
    }

    fn noOpen(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: types.ScanOptions) !reads.RelationalReadView {
        return error.UnexpectedOpen;
    }

    fn graphInvoke(raw: *anyopaque, alloc: std.mem.Allocator, _: []const u8, cancellation: CancellationToken) ![]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        try cancellation.check();
        self.materialized = true;
        if (self.stage != .authorized) {
            self.disconnect();
            try t.expectError(error.Canceled, cancellation.check());
            if (self.stage == .change_policy) return error.RowPolicyDenied;
        }
        return alloc.dupe(u8, "{}");
    }

    fn close(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.closes += 1;
        if (self.view) |view| view.deinit();
    }

    fn allocator(self: *@This()) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .resize = std.mem.Allocator.noResize, .remap = std.mem.Allocator.noRemap, .free = free } };
    }

    // The first allocation after the native result returns belongs
    // to the real codec. Race a scoped disconnect at that boundary.
    fn allocate(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.materialized and !self.encoding) {
            self.encoding = true;
            if (self.stage == .encode) self.disconnect();
            if (self.stage == .change_policy) self.policy_changed.?.* = true;
        }
        return a.rawAlloc(len, alignment, ra);
    }

    fn free(_: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        a.rawFree(bytes, alignment, ra);
    }
};

pub const implementation_tests = implementationTests();
fn implementationTests() type {
    if (!@import("builtin").is_test or @import("storage_source_options").control_only) return struct {};
    return struct {
        test "protected owner-local statement pins reject retained read owner disconnect during page encoding" {
            const t = std.testing;
            const a = t.allocator;
            const local = @import("antfly_local_sources");
            const sources = @import("antfly_source_root").antfly_sources;
            const rpc = @import("retained_read_rpc.zig");
            const Mode = @import("../storage/retained_grant_fixture.zig").Mode;
            const scope = registry_mod.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 1 };
            const Probe = DeliveryProbe;
            const Stage = Probe.Stage;

            for ([_]Mode{ .document, .relational }) |mode| {
                var dir = try local.common_test_directory.TestDirectory.init("protected-retained-page");
                defer dir.cleanup();
                var key = local.storage_lsm_backend_mod.WalProtection.initForDirectory(t.io, &@splat(11), @splat(41));
                defer key.deinit();
                var db = try sources.selected_db.DB.open(a, dir.path(), .{
                    .primary_backend = .{ .lsm = .{ .wal_protection = &key } },
                    .start_optional_runtimes = false,
                    .start_index_workers = false,
                });
                defer db.close();
                try db.setSchemaJson(a, mode.schema());
                try db.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"before\"}" }} });
                const readers = db.core.primary_store_owner.lsmBackend().?.statementReadStats().?.readers;
                var source = sources.table_reads.BoundTableReadSource.init("docs", scope.group_id, &db, @import("../raft/read_gate.zig").alreadyReadSafeBarrier());
                const stages = [_]Stage{ .materialize, .encode, .authorized };
                var probes: [stages.len]Probe = undefined;
                var tokens: [stages.len]registry_mod.Token = undefined;
                var registry = try registry_mod.Registry.init(a, t.io, 1, stages.len, stages.len, 60 * std.time.ns_per_s);
                defer registry.deinit();
                const owner = Owner{ .registry = &registry, .source = source.source() };
                for (&probes, &tokens, stages, 1..) |*probe, *token, stage, connection| {
                    var admission = try Owner.Admission(.cursor).begin(owner, scope, connection, time.monotonicNs() + 30 * std.time.ns_per_s, .{ .alloc = a, .view = undefined });
                    defer admission.deinit();
                    const view = (try owner.source.openRelationalRead(a, "docs", "", "", .{
                        .relational_query = .{ .fields = &.{"body"}, .schema_version = scope.schema_version },
                        .limit = 1,
                        .cancellation = CancellationToken.fromAtomic(&admission.value.cancelled),
                    }, .stale)) orelse return error.TableNotFound;
                    errdefer view.deinit();
                    probe.* = .{ .scope = scope, .registry = &registry, .connection = connection, .readers = readers, .stage = stage, .view = view };
                    admission.value.view = .{ .ptr = probe, .vtable = &.{ .next = Probe.next, .close = Probe.close } };
                    token.* = try admission.publish();
                }
                try db.batch(.{ .writes = &.{.{ .key = "doc:a", .value = "{\"body\":\"after\"}" }} });
                for (&probes, tokens, 0..) |*probe, token, i| {
                    const count = stages.len - i;
                    try t.expectEqual(count, readers.load(.acquire));
                    const alloc = probe.allocator();
                    const request = rpc.Request{ .operation = .next, .schema_version = scope.schema_version, .token = token, .limit = 1 };
                    if (probe.stage == .authorized) {
                        const bytes = try rpc.execute(alloc, owner, scope, "docs", request);
                        defer alloc.free(bytes);
                        var page = try rpc.decodePage(a, bytes, 0, scope.schema_version, 1);
                        defer page.deinit();
                        try t.expectEqual(1, page.rows.len);
                        try t.expectEqualStrings("before", (try page.rows[0].cell("body")).value.string);
                        try registry.close(token, scope);
                    } else {
                        try t.expectError(error.RetainedReadExpired, rpc.execute(alloc, owner, scope, "docs", request));
                        try t.expectEqual(count, probe.held_on_cancel);
                    }
                    try t.expect(probe.materialized);
                    try t.expect(!probe.closed_during_cancel);
                    try t.expectEqual(probe.stage != .materialize, probe.encoding);
                    try t.expectEqual(1, probe.closes);
                    try t.expectEqual(count - 1, readers.load(.acquire));
                    try t.expectError(error.RetainedReadNotFound, owner.next(a, scope, token, 0, 1));
                }
            }
        }
    };
}

pub const consumer_tests = consumerTests();
comptime {
    if (@import("builtin").is_test) _ = implementation_tests;
    if (@import("builtin").is_test) _ = consumer_tests;
}
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const root = @import("antfly_source_root");
    if (@hasDecl(root, "implementation_tests_only") and root.implementation_tests_only) return struct {};
    return struct {
        test "retained read owner graph invocation borrows the graph signal through disconnect" {
            const t = std.testing;
            const a = t.allocator;
            const rpc = @import("retained_read_rpc.zig");
            const scope: registry_mod.Scope = .{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
            for ([_]DeliveryProbe.Stage{ .authorized, .materialize, .change_policy }) |stage| {
                var registry = try registry_mod.Registry.init(a, t.io, 1, 1, 1, 30 * std.time.ns_per_s);
                var probe: DeliveryProbe = .{ .stage = stage, .registry = &registry, .connection = 1, .scope = scope };
                defer registry.deinit();
                const owner: Owner = .{ .registry = &registry, .source = undefined };
                const token = token: {
                    var admission = try Owner.Admission(.graph_snapshot).begin(owner, scope, 1, time.monotonicNs() + 10 * std.time.ns_per_s, .{ .alloc = a, .read = .{
                        .ptr = &probe,
                        .vtable = &.{ .invoke = undefined, .invoke_with_cancellation = DeliveryProbe.graphInvoke, .release = DeliveryProbe.close },
                    } });
                    defer admission.deinit();
                    break :token try admission.publish();
                };
                const request: rpc.Request = .{ .operation = .graph_invoke, .schema_version = scope.schema_version, .token = token, .graph_body = "{}" };
                const result = rpc.execute(a, owner, scope, "docs", request);
                switch (stage) {
                    .authorized => {
                        const payload = try result;
                        defer a.free(payload);
                        try t.expectEqualStrings("{}", payload);
                        try registry.close(token, scope);
                    },
                    .materialize => try t.expectError(error.RetainedReadExpired, result),
                    .change_policy => try t.expectError(error.RowPolicyDenied, result),
                    .encode => unreachable,
                }
                try t.expect(probe.materialized and !probe.closed_during_cancel);
                try t.expectEqual(1, probe.closes);
                try t.expectError(error.RetainedReadNotFound, rpc.execute(a, owner, scope, "docs", request));
            }
        }

        test "retained read owner checks lease through graph and cursor reply encoding" {
            const t = std.testing;
            const a = t.allocator;
            const rpc = @import("retained_read_rpc.zig");
            const scope: registry_mod.Scope = .{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
            for ([_]@FieldType(rpc.Request, "operation"){ .normalize, .range_proofs, .graph_page }) |op| {
                var registry = try registry_mod.Registry.init(a, t.io, 1, 1, 1, 30 * std.time.ns_per_s);
                var probe: DeliveryProbe = .{ .stage = .encode, .registry = &registry, .connection = 1, .scope = scope };
                defer registry.deinit();
                const owner: Owner = .{ .registry = &registry, .source = undefined };
                const deadline = time.monotonicNs() + 10 * std.time.ns_per_s;
                var request: rpc.Request = .{ .operation = op, .schema_version = scope.schema_version, .connection = 1 };
                if (op == .graph_page) {
                    var admission = try Owner.Admission(.snapshot).begin(owner, scope, 1, deadline, .{ .alloc = a, .snapshot = .{
                        .ptr = &probe,
                        .vtable = &.{ .graph_page = DeliveryProbe.graphPage, .open = DeliveryProbe.noOpen, .release = DeliveryProbe.close },
                    } });
                    defer admission.deinit();
                    request.token = try admission.publish();
                    request.graph_page_request = .{ .index = "related", .key = "doc:a" };
                } else {
                    var admission = try Owner.Admission(.cursor).begin(owner, scope, 1, deadline, .{ .alloc = a, .view = .{
                        .ptr = &probe,
                        .vtable = &.{ .range_proofs = DeliveryProbe.proofs, .normalize = DeliveryProbe.normalize, .next = DeliveryProbe.next, .close = DeliveryProbe.close },
                    } });
                    defer admission.deinit();
                    request.token = try admission.publish();
                    if (op == .normalize) request.writes = &.{.{ .key = "doc:a", .value = "{}" }};
                }
                try t.expectError(error.RetainedReadExpired, rpc.execute(probe.allocator(), owner, scope, "docs", request));
                try t.expect(probe.encoding and !probe.closed_during_cancel);
                try t.expectEqual(1, probe.closes);
                try t.expectError(error.RetainedReadNotFound, rpc.execute(a, owner, scope, "docs", request));
            }
        }

        test "retained read owner cancellation and expiry during capture or fork release unfinished resources" {
            const Fixture = struct {
                registry: *registry_mod.Registry,
                stage: enum { capture, snapshot, cursor, done } = .capture,
                captures: usize = 0,
                forks: usize = 0,
                cursors: usize = 0,
                opens: usize = 0,
                const scope = registry_mod.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
                const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };

                fn acquire(raw: *anyopaque, _: std.mem.Allocator, _: metadata.CatalogRouteFence, _: u64, _: []const u8, opts: types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.StatementReadFence {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if (self.stage == .capture) {
                        self.registry.expire(std.math.maxInt(u64), 2);
                        try std.testing.expectError(error.Canceled, opts.cancellation.?.check());
                    }
                    return .{ .ptr = raw, .vtable = &.{ .validate = validate, .open = undefined, .capture_snapshot = fork, .release = release } };
                }
                fn validate(_: *anyopaque) !void {}
                fn release(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.captures += 1;
                }
                fn fork(raw: *anyopaque, _: std.mem.Allocator) !Owner.Native.Snapshot {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    // A cancel reaches the registry while the native snapshot
                    // is still being constructed and no reply token exists.
                    if (self.stage == .snapshot) self.registry.disconnectScoped(scope, 2);
                    return .{ .ptr = raw, .vtable = &.{ .open = openView, .release = closeSnapshot } };
                }
                fn closeSnapshot(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.forks += 1;
                }
                fn openView(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.opens += 1;
                    if (self.stage == .cursor) {
                        self.registry.disconnectScoped(scope, 3);
                        try std.testing.expectError(error.Canceled, opts.cancellation.?.check());
                    }
                    return .{ .ptr = raw, .vtable = &.{ .next = undefined, .close = closeCursor } };
                }
                fn closeCursor(raw: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    self.cursors += 1;
                }
            };
            var registry = try registry_mod.Registry.init(std.testing.allocator, std.testing.io, 1, 2, 2, 10 * std.time.ns_per_s);
            defer registry.deinit();
            var fixture = Fixture{ .registry = &registry };
            const owner = Owner{ .registry = &registry, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = Fixture.acquire } } };
            const principal = Fixture.scope;
            const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
            const opts = types.ScanOptions{ .relational_query = .{ .fields = &.{} } };
            try std.testing.expectError(error.RetainedReadExpired, owner.capture(principal, 1, Fixture.route, "rows", deadline));
            try std.testing.expectEqual(1, fixture.captures);
            fixture.stage = .snapshot;
            const parent = (try owner.capture(principal, 1, Fixture.route, "rows", deadline)).?;
            try std.testing.expectError(error.RetainedReadExpired, owner.captureSnapshot(principal, parent, 2, deadline));
            try std.testing.expectEqual(1, fixture.forks);
            try owner.validateCapture(principal, parent);
            fixture.stage = .cursor;
            const child = try owner.captureSnapshot(principal, parent, 2, deadline);
            // A saturated registry cannot start even transient native work.
            try std.testing.expectError(error.RetainedReadAdmissionExceeded, owner.openSnapshot(principal, child, 3, "", "", opts, deadline));
            try std.testing.expectEqual(0, fixture.opens);
            try registry.close(parent, principal);
            try std.testing.expectError(error.RetainedReadExpired, owner.openSnapshot(principal, child, 3, "", "", opts, deadline));
            try std.testing.expectEqual(1, fixture.cursors);
            fixture.stage = .done;
            const cursor = try owner.openSnapshot(principal, child, 3, "", "", opts, deadline);
            try registry.close(cursor, principal);
            try registry.close(child, principal);
            try std.testing.expectEqual(2, fixture.captures);
            try std.testing.expectEqual(2, fixture.forks);
            try std.testing.expectEqual(2, fixture.cursors);
        }

        test "retained read owner binds unit payloads to scored leases and rechecks policy after expansion" {
            const Read = Owner.Native.RankedRead;
            const Fixture = struct {
                const id = "af1:asset:ZA:dQ:unit:cA";
                const envelope =
                    \\{"_hierarchy_unit_revision_token":"proof"}
                ;
                changed: bool = false,
                revoke: bool = false,

                fn validate(raw: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    if (self.changed) return error.RowPolicyCatalogChanged;
                }
                fn release(_: *anyopaque) void {}
                fn search(_: *anyopaque, a: std.mem.Allocator, _: []const Read.Stats) !types.SearchResult {
                    const hits = try a.alloc(types.SearchHit, 1);
                    errdefer a.free(hits);
                    hits[0] = .{ .id = try a.dupe(u8, id), .score = 1 };
                    errdefer hits[0].deinit(a);
                    hits[0].stored_data = try a.dupe(u8, envelope);
                    hits[0].artifact_ref = try (types.ArtifactRef{ .kind = .asset, .document_id = @constCast("d"), .name = @constCast("u"), .unit_id = @constCast("p") }).clone(a);
                    return .{ .alloc = a, .hits = hits, .total_hits = 1, .read_revision = 6, .target_revision = 6, .read_projection = try a.dupe(u8, "{\"field\":\"body\"}") };
                }
                fn units(raw: *anyopaque, a: std.mem.Allocator, _: []const Read.Stats, keys: []const Read.UnitKey, expand: bool) ![]Read.UnitEvidence {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    try std.testing.expect(!expand);
                    try std.testing.expectEqualStrings(id, keys[0].id);
                    try std.testing.expectEqualStrings(envelope, keys[0].envelope);
                    if (self.revoke) self.changed = true;
                    const rows = try a.alloc(Read.UnitEvidence, 1);
                    rows[0] = .{ .hydrated = true, .stored_data = null, .chunk_hits = &.{} };
                    return rows;
                }
            };
            const a = std.testing.allocator;
            var registry = try registry_mod.Registry.init(a, std.testing.io, 1, 4, 4, 10 * std.time.ns_per_s);
            defer registry.deinit();
            const scope = registry_mod.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
            const body =
                \\{"full_text_search":{"match":"needle","field":"body"},"fields":[],"limit":2,"hierarchy":{"group_by":{"level":"unit"}},"consistency":{"mode":"published"}}
            ;
            var fixture = Fixture{};
            const owner = Owner{ .registry = &registry, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined } } };
            const token = try owner.prepareRanked(scope, 17, "rows", body, time.monotonicNs() + 5 * std.time.ns_per_s, .fenced);
            defer registry.close(token, scope) catch unreachable;
            {
                var lease = try registry.borrow(token, scope, .ranked, time.monotonicNs());
                defer lease.deinit();
                const state: *Owner.Ranked = @ptrCast(@alignCast(lease.resource.ptr));
                state.read = .{
                    .ptr = &fixture,
                    .vtable = &.{ .validate = Fixture.validate, .field = undefined, .stats = undefined, .search = Fixture.search, .units = Fixture.units, .temporal = undefined, .release = Fixture.release },
                    .read_revision = 6,
                    .target_revision = 6,
                    .schema_version = 5,
                    .identity_generation = 4,
                    .range_digest = Read.rangeDigest("", ""),
                };
            }
            const rpc = @import("retained_read_rpc.zig");
            var request = rpc.Request{
                .operation = .ranked_search,
                .ranked_lists = &.{&.{}},
                .schema_version = 5,
                .connection = 17,
                .token = token,
                .ranked_units = .{ .offset = 0, .expand = false, .keys = &.{.{ .id = Fixture.id, .envelope = Fixture.envelope }} },
            };
            try std.testing.expectError(error.RetainedReadSequenceMismatch, rpc.execute(a, owner, scope, "rows", request));
            const encoded = try owner.rankedSearch(scope, token, a, request.ranked_lists.?);
            defer a.free(encoded);
            var page = try @import("antfly_local_sources").api_local_query_contract.parsePinnedSearchResult(a, encoded, 6, 6);
            defer page.deinit();
            try std.testing.expectEqualStrings(Fixture.envelope, page.hits[0].stored_data.?);
            const keys = try Read.unitKeys(a, page.hits);
            defer a.free(keys);
            request.ranked_units.?.keys = keys;
            var changed = scope;
            changed.authorization_revision += 1;
            try std.testing.expectError(error.RetainedReadScopeChanged, rpc.execute(a, owner, changed, "rows", request));
            request.connection = 18;
            try std.testing.expectError(error.RetainedReadScopeChanged, rpc.execute(a, owner, scope, "rows", request));
            request.connection = 17;
            const response = try rpc.execute(a, owner, scope, "rows", request);
            defer a.free(response);
            const parsed = try std.json.parseFromSlice(Owner.UnitReply, a, response, .{});
            defer parsed.deinit();
            try std.testing.expect(parsed.value.rows[0].hydrated and parsed.value.rows[0].stored_data == null);
            try std.testing.expectError(error.RetainedReadSequenceMismatch, rpc.execute(a, owner, scope, "rows", request));
            request.ranked_units.?.offset = 1;
            fixture.revoke = true;
            try std.testing.expectError(error.RowPolicyCatalogChanged, rpc.execute(a, owner, scope, "rows", request));
            try std.testing.expectError(error.RetainedReadSequenceMismatch, rpc.execute(a, owner, scope, "rows", request));
        }

        test "retained read owner owns controls across capture release and cursor expiry" {
            const Fixture = struct {
                capture_token: CancellationToken = .none,
                cursor_token: CancellationToken = .none,
                captures_closed: usize = 0,
                published_captures: usize = 0,
                fence_validations: usize = 0,
                reject_frozen: bool = false,
                legacy: bool = false,
                expire_short: ?struct { registry: *registry_mod.Registry, at: u64 } = null,
                admission_lineage: ?[16]u8 = null,
                admission_closes: usize = 0,
                admissions: usize = 0,
                lose_authority: bool = false,
                displace_published: bool = false,
                ranked_token: CancellationToken = .none,
                ranked_closed: usize = 0,
                binds: usize = 0,
                policy_changed: bool = false,
                delivery: ?*DeliveryProbe = null,
                revoke: ?struct { registry: *registry_mod.Registry, scope: registry_mod.Scope } = null,
                snapshots_closed: usize = 0,
                cursors_closed: usize = 0,

                fn capture(ptr: *anyopaque, _: std.mem.Allocator, route: metadata.CatalogRouteFence, _: u64, _: []const u8, opts: types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.StatementReadFence {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (opts.published_statement) {
                        try std.testing.expect(opts.ranked_fence_only and route.statement_timeline != null);
                        if (self.displace_published) {
                            self.displace_published = false;
                            return error.PublishedOwnerDisplaced;
                        }
                        self.published_captures += 1;
                    }
                    self.capture_token = opts.cancellation.?;
                    try std.testing.expectEqual(self.capture_token.ptr, route.admission_cancellation.ptr);
                    return .{ .ptr = self, .vtable = &.{ .validate = validate, .open = open, .capture_snapshot = captureSnapshot, .capture_ranked = captureRanked, .release = release } };
                }
                const Read = Owner.Native.RankedRead;
                const callbacks: Read.VTable = .{ .validate_admission = validatePublishedFixture, .bind_scope = bindScope, .authorize_graph_keys = authorizeGraphKeys, .align_reserved = changePolicyDuringPoll, .validate = validateRankedFixture, .field = field, .stats = stats, .search = search, .temporal = temporal, .release = releaseRanked };
                const legacy_callbacks: Read.VTable = blk: {
                    var legacy_table = callbacks;
                    legacy_table.validate_admission = null;
                    break :blk legacy_table;
                };

                fn captureRanked(ptr: *anyopaque, a: std.mem.Allocator, input: Owner.Native.RankedInput) !Read {
                    const allocation = try a.create(u8);
                    defer a.destroy(allocation);
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expectEqualStrings("rows", input.table);
                    try std.testing.expectEqualStrings("needle", input.request.full_text.?.match.text);
                    self.ranked_token = input.request.cancellation.?;
                    try std.testing.expect(self.ranked_token.ptr != self.capture_token.ptr);
                    self.admission_closes = self.captures_closed;
                    if (self.expire_short) |expiry| expiry.registry.expire(expiry.at, expiry.registry.slots.len);
                    const T = Owner.Native.timeline.Time;
                    const window: ?Owner.Native.timeline.Window = if (self.admission_lineage) |lineage| Owner.Native.timeline.Window.init(lineage, @splat(7), .{ .since = T.tick(3), .upper = T.tick(9) }, 82, 82) else null;
                    return .{ .ptr = self, .sequence_domain = if (window != null) @splat(7) else null, .visibility_window = window, .vtable = if (self.legacy) &legacy_callbacks else &callbacks, .read_revision = 6, .target_revision = 6, .identity_generation = 9, .range_digest = Read.rangeDigest("", ""), .schema_version = input.schema_version };
                }
                fn temporal(ptr: *anyopaque, a: std.mem.Allocator, _: ?[]const u8, _: Read.TraceContext) ![]u8 {
                    try validateRankedFixture(ptr);
                    return a.dupe(u8, "[]");
                }
                fn authorizeGraphKeys(ptr: *anyopaque, a: std.mem.Allocator, keys: []const []const u8) ![]bool {
                    try validateRankedFixture(ptr);
                    const allowed = try a.alloc(bool, keys.len);
                    for (keys, allowed) |key, *decision| decision.* = std.mem.eql(u8, key, "allowed");
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.delivery) |probe| probe.materialized = true;
                    return allowed;
                }
                fn bindScope(ptr: *anyopaque, req: types.SearchRequest) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.binds += 1;
                    try std.testing.expectEqualStrings("positive", req.filter_query_json);
                    try std.testing.expectEqualStrings("negative", req.exclusion_query_json);
                    try std.testing.expectEqualStrings("binding", req.doc_filter_bindings[0].name);
                    try std.testing.expectEqualStrings("list", req.list_filters[0].list);
                    try std.testing.expectEqualStrings("", req.authorization_filter_query_json);
                }
                fn changePolicyDuringPoll(ptr: *anyopaque) !?u64 {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.policy_changed = true;
                    return null;
                }
                fn validatePublishedFixture(ptr: *anyopaque, until: u64, unchanged: bool) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try std.testing.expect(!unchanged and time.monotonicNs() < until);
                    try std.testing.expectEqual(self.admission_closes + 1, self.captures_closed);
                    try validateRankedFixture(ptr);
                    self.admissions += 1;
                    if (self.revoke) |action| action.registry.disconnectScoped(action.scope, 2);
                    if (self.lose_authority) return error.SqlRelationOwnerChanged;
                }
                fn validateRankedFixture(ptr: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (self.policy_changed) return error.RowPolicyCatalogChanged;
                    try self.ranked_token.check();
                }
                fn field(_: *anyopaque, _: usize) !?[]const u8 {
                    return "body";
                }
                fn stats(ptr: *anyopaque, _: std.mem.Allocator, _: usize) !Read.Stats {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try self.ranked_token.check();
                    return &.{};
                }
                fn search(ptr: *anyopaque, a: std.mem.Allocator, _: []const Read.Stats) !types.SearchResult {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try self.ranked_token.check();
                    // Simulate work already completing as the caller disconnects.
                    if (self.revoke) |action| action.registry.disconnectScoped(action.scope, 2);
                    return .{ .alloc = a, .hits = &.{}, .total_hits = 0, .read_revision = 6, .target_revision = 6, .read_projection = try a.dupe(u8, "{\"field\":\"body\"}") };
                }
                fn releaseRanked(ptr: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.ranked_closed += 1;
                }
                fn captureSnapshot(ptr: *anyopaque, _: std.mem.Allocator) !@import("antfly_local_sources").storage_statement_read_fence.Snapshot {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try self.capture_token.check();
                    return .{ .ptr = self, .vtable = &.{ .open = open, .release = releaseSnapshot } };
                }
                fn releaseSnapshot(ptr: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.snapshots_closed += 1;
                }
                pub fn validate(ptr: *anyopaque) !void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.fence_validations += 1;
                    if (self.reject_frozen) return error.ReadUnavailable;
                    try self.capture_token.check();
                }
                fn release(ptr: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.captures_closed += 1;
                }
                fn open(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, opts: types.ScanOptions) !reads.RelationalReadView {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.cursor_token = opts.cancellation.?;
                    try std.testing.expectEqual(@as(?u32, 5), opts.relational_query.?.schema_version);
                    try std.testing.expect(self.cursor_token.ptr != self.capture_token.ptr);
                    return .{ .ptr = self, .vtable = &.{ .next = next, .close = close } };
                }
                fn next(ptr: *anyopaque, alloc: std.mem.Allocator, _: u32) !reads.RelationalReadView.Page {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    try self.cursor_token.check();
                    return .{ .arena = std.heap.ArenaAllocator.init(alloc), .rows = &.{}, .after = null };
                }
                fn close(ptr: *anyopaque) void {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    self.cursors_closed += 1;
                }
            };
            var registry = try registry_mod.Registry.init(std.testing.allocator, std.testing.io, 1, 8, 8, 10 * std.time.ns_per_s);
            defer registry.deinit();
            var fixture: Fixture = .{};
            const owner = Owner{ .registry = &registry, .source = .{ .ptr = &fixture, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = Fixture.capture } } };
            const scope = registry_mod.Scope{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
            const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 2, .topology_epoch = 4, .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } } };
            const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
            const a = std.testing.allocator;
            var body = "{\"full_text_search\":{\"match\":\"needle\",\"field\":\"body\"}}".*;
            const ranked = try owner.prepareRanked(scope, 2, "rows", &body, deadline, .fenced);
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.pinRanked(scope, ranked, ranked, .scoped));
            @memset(&body, 0);
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.rankedStats(scope, ranked, a, 0));
            const capture = (try owner.capture(scope, 1, route, "rows", deadline)).?;
            {
                var borrowed = try registry.borrow(ranked, scope, .ranked, time.monotonicNs());
                const state: *Owner.Ranked = @ptrCast(@alignCast(borrowed.resource.ptr));
                const limit = state.budget.limit;
                state.budget.limit = state.budget.live;
                borrowed.deinit();
                try std.testing.expectError(error.RetainedReadAdmissionExceeded, owner.pinRanked(scope, ranked, capture, .fenced));
                var retry = try registry.borrow(ranked, scope, .ranked, time.monotonicNs());
                defer retry.deinit();
                const ready: *Owner.Ranked = @ptrCast(@alignCast(retry.resource.ptr));
                try std.testing.expect(ready.read == null);
                ready.budget.limit = limit;
            }
            const resolved = Owner.RankedScope{ .filter_query_json = "positive", .exclusion_query_json = "negative", .doc_filter_bindings = &.{.{ .name = "binding", .filter_query_json = "{}" }}, .list_filters = &.{.{ .list = "list", .filter_query_json = "{}" }} };
            const before_external = fixture.fence_validations;
            const revision = try owner.pinRanked(scope, ranked, capture, .fenced);
            try std.testing.expectEqual(before_external + 2, fixture.fence_validations);
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.bindRankedScope(scope, ranked, resolved));
            try std.testing.expectEqual(6, revision.read_revision);
            try std.testing.expect(try owner.alignRanked(scope, ranked) == null);
            {
                var borrowed = try registry.borrow(ranked, scope, .ranked, time.monotonicNs());
                const state: *Owner.Ranked = @ptrCast(@alignCast(borrowed.resource.ptr));
                const saved = state.read.?;
                state.read.?.reserved = true;
                state.read.?.target_revision += 1;
                state.read.?.target_identity_generation = 10;
                borrowed.deinit();
                // A negative poll cannot authorize a new fallback capture.
                try std.testing.expectError(error.RowPolicyCatalogChanged, owner.alignRanked(scope, ranked));
                fixture.policy_changed = false;
                var again = try registry.borrow(ranked, scope, .ranked, time.monotonicNs());
                defer again.deinit();
                const current: *Owner.Ranked = @ptrCast(@alignCast(again.resource.ptr));
                current.read = saved;
            }
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.pinRanked(scope, ranked, capture, .fenced));
            try owner.validateCapture(scope, capture);
            const snapshot = try owner.captureSnapshot(scope, capture, 1, deadline);
            const cursor = try owner.open(scope, capture, 1, "", "", .{ .relational_query = .{ .fields = &.{} } }, deadline);
            try registry.close(capture, scope);
            try std.testing.expectEqual(1, fixture.captures_closed);
            // A valid RPC lease cannot override changed local row policy.
            // The fixture still returns rows and statistics from its pin.
            fixture.policy_changed = true;
            try std.testing.expectError(error.RowPolicyCatalogChanged, owner.rankedStats(scope, ranked, a, 0));
            try std.testing.expectError(error.RowPolicyCatalogChanged, owner.rankedSearch(scope, ranked, a, &.{&.{}}));
            fixture.policy_changed = false;
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.alignRanked(scope, ranked));
            const folded = try owner.rankedTemporal(scope, ranked, a, null);
            defer a.free(folded);
            try std.testing.expectEqualStrings("[]", folded);
            const encoded_stats = try owner.rankedStats(scope, ranked, a, 0);
            defer a.free(encoded_stats);
            try std.testing.expect(std.mem.indexOf(u8, encoded_stats, "body") != null);
            const encoded_hits = try owner.rankedSearch(scope, ranked, a, &.{&.{}});
            defer a.free(encoded_hits);
            var revoked = scope;
            revoked.authorization_revision += 1;
            try std.testing.expectError(error.RetainedReadScopeChanged, owner.rankedSearch(revoked, ranked, a, &.{&.{}}));
            try std.testing.expectError(error.InvalidRemoteResponse, @import("antfly_local_sources").api_local_query_contract.parsePinnedSearchResult(a, encoded_hits, 7, 7));
            try std.testing.expectError(error.InvalidRemoteResponse, @import("antfly_local_sources").api_local_query_contract.parsePinnedSearchResult(a, encoded_hits, 6, 7));
            fixture.revoke = .{ .registry = &registry, .scope = scope };
            try std.testing.expectError(error.RetainedReadExpired, owner.rankedSearch(scope, ranked, a, &.{&.{}}));
            fixture.revoke = null;
            try std.testing.expectEqual(1, fixture.ranked_closed);
            try std.testing.expectError(error.RetainedReadNotFound, owner.rankedStats(scope, ranked, a, 0));
            var wrong_scope = scope;
            wrong_scope.group_id += 1;
            try std.testing.expectError(error.RetainedReadScopeChanged, owner.openSnapshot(wrong_scope, snapshot, 1, "", "", .{ .relational_query = .{ .fields = &.{} } }, deadline));
            const delayed = try owner.openSnapshot(scope, snapshot, 1, "", "", .{ .relational_query = .{ .fields = &.{} } }, deadline);
            try registry.close(snapshot, scope);
            try std.testing.expectEqual(1, fixture.snapshots_closed);
            a.free(try owner.next(a, scope, delayed, 0, 10));
            a.free(try owner.next(a, scope, cursor, 0, 10));
            try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.next(std.testing.allocator, scope, cursor, 0, 10));
            try std.testing.expectEqual(0, fixture.cursors_closed);
            registry.expire(deadline, 8);
            try std.testing.expectEqual(2, fixture.cursors_closed);
            try std.testing.expectError(error.RetainedReadNotFound, owner.next(std.testing.allocator, scope, cursor, 1, 10));

            // Drive the same fixture through authenticated-transport framing.
            // The HTTP response buffer is destroyed before the next phase.
            const Peer = struct {
                const http = @import("antfly_local_sources").common_http_http_common;
                const rpc = @import("retained_read_rpc.zig");
                local: Owner,
                bound: registry_mod.Scope,
                last_statement: u128 = 0,
                stale_prepare_reply: bool = false,
                stale_fence_reply: bool = false,
                fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    var packet = try std.json.parseFromSlice(rpc.Request, alloc, request.body, .{});
                    defer packet.deinit();
                    self.last_statement = 0;
                    for (request.headers) |header| {
                        if (std.mem.eql(u8, header.name, "x-antfly-statement-id"))
                            self.last_statement = try std.fmt.parseInt(u128, header.value, 10);
                    }
                    var bytes = try rpc.execute(alloc, self.local, self.bound, "rows", packet.value);
                    errdefer alloc.free(bytes);
                    if (self.stale_prepare_reply and packet.value.operation == .ranked_prepare) {
                        const reply = try std.json.parseFromSlice(rpc.Response, alloc, bytes, .{});
                        defer reply.deinit();
                        const stale = try rpc.encode(alloc, .{ .token = reply.value.token, .sequence = 7 });
                        alloc.free(bytes);
                        bytes = stale;
                    }
                    if (self.stale_fence_reply and packet.value.operation == .ranked_fence) {
                        const stale = try std.json.Stringify.valueAlloc(alloc, rpc.Response{ .busy = true, .sequence = 32 }, .{});
                        alloc.free(bytes);
                        bytes = stale;
                    }
                    const headers = try alloc.alloc(http.Header, 1);
                    errdefer alloc.free(headers);
                    const name = try alloc.dupe(u8, metadata.catalog_route_fence_ack_header);
                    errdefer alloc.free(name);
                    headers[0] = .{ .name = name, .value = try alloc.dupe(u8, metadata.catalog_route_fence_ack_value) };
                    return .{ .status = 200, .body = bytes, .headers = headers };
                }
            };
            var peer = Peer{ .local = owner, .bound = scope };
            peer.local.source.route_fence = route;
            peer.local.source.remote_statement_fences_safe = true;
            const transport = Peer.http.RequestExecutor{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = Peer.execute } };
            const Client = @import("retained_read_client.zig").Client;
            const payload = "{\"full_text_search\":{\"match\":\"needle\",\"field\":\"body\"}}";
            {
                // A former mask is not an acknowledgement. Even if the
                // owner issued a token, reject it and retire the connection.
                peer.stale_prepare_reply = true;
                const rejected = registry.sequence + 1;
                try std.testing.expectError(error.InvalidRetainedReadResponse, Client.Ranked.prepare(a, transport, "http://peer", "rows", route, 5, payload, deadline, null, null, .fenced, 0));
                try std.testing.expectEqual(rejected, registry.sequence);
                for (registry.slots) |slot| if (slot.entry) |live|
                    try std.testing.expect(live.token.sequence != rejected);
                peer.stale_prepare_reply = false;
            }
            {
                var remote = try Client.Ranked.prepare(a, transport, "http://peer", "rows", route, 5, payload, time.monotonicNs() + 5 * std.time.ns_per_s, null, null, .fenced, 0);
                defer remote.deinit();
                {
                    const fence = (try Client.capture(a, transport, "http://peer", "rows", route, 5, null)).?;
                    defer fence.deinit();
                    try remote.pin(fence);
                    try fence.validate();
                }
                try std.testing.expectEqual(2, fixture.captures_closed);
                var observed = try remote.component(a, 0);
                defer observed.deinit();
                try std.testing.expectEqualStrings("body", observed.value.field.?);
                var result = try remote.search(a, &.{observed.value.stats});
                defer result.deinit();
                try std.testing.expectEqual(@as(?u64, 6), result.read_revision);
                try std.testing.expectEqualStrings("{\"field\":\"body\"}", result.read_projection.?);
                try std.testing.expectEqual(0, result.hits.len);
                try remote.validateCurrent();
                peer.bound.authorization_revision += 1;
                try std.testing.expectError(error.RetainedReadScopeChanged, remote.validateCurrent());
                peer.bound.authorization_revision -= 1;
            }
            {
                var remote = try Client.Ranked.prepare(a, transport, "http://peer", "rows", route, 5, payload, time.monotonicNs() + 5 * std.time.ns_per_s, null, null, .scoped, 0);
                defer remote.deinit();
                const token = remote.client.token;
                try std.testing.expectError(error.RetainedReadSequenceMismatch, remote.pinPublished());
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.pinRanked(scope, token, token, .fenced));
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.bindRankedScope(scope, token, resolved));
                {
                    const fence = (try Client.capture(a, transport, "http://peer", "rows", route, 5, null)).?;
                    defer fence.deinit();
                    try remote.pin(fence);
                }
                try remote.validateCurrent();
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.rankedStats(scope, token, a, 0));
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.rankedSearch(scope, token, a, &.{&.{}}));
                try std.testing.expectError(error.RetainedReadScopeChanged, owner.bindRankedScope(revoked, token, resolved));
                const keys: []const []const u8 = &.{ "hidden", "allowed", "hidden" };
                const connection = remote.client.connection;
                try std.testing.expectError(error.RetainedReadScopeChanged, owner.authorizeRankedGraphKeys(revoked, token, connection, a, keys));
                try std.testing.expectError(error.RetainedReadScopeChanged, owner.authorizeRankedGraphKeys(scope, token, connection ^ 1, a, keys));
                const excessive: [257][]const u8 = @splat("x");
                try std.testing.expectError(error.InvalidRetainedReadQuery, remote.authorizeGraphKeys(a, &excessive));
                const large = try a.alloc(u8, 256 * 1024);
                defer a.free(large);
                try std.testing.expectError(error.InvalidRetainedReadQuery, Owner.validateGraphKeys(&.{ large, "x" }));
                for (0..2) |_| {
                    const allowed = try remote.authorizeGraphKeys(a, keys);
                    defer a.free(allowed);
                    try std.testing.expectEqualSlices(bool, &.{ false, true, false }, allowed);
                    try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.alignRanked(scope, token));
                    try std.testing.expectError(error.RetainedReadSequenceMismatch, remote.alignReserved());
                }
                try remote.bindScope(.{
                    .filter_query_json = resolved.filter_query_json,
                    .exclusion_query_json = resolved.exclusion_query_json,
                    .doc_filter_bindings = resolved.doc_filter_bindings,
                    .list_filters = resolved.list_filters,
                    .authorization_filter_query_json = "must stay local",
                });
                try std.testing.expectError(error.RetainedReadSequenceMismatch, remote.bindScope(.{}));
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.bindRankedScope(scope, token, resolved));
                try std.testing.expectError(error.RetainedReadSequenceMismatch, remote.authorizeGraphKeys(a, keys));
                try std.testing.expectError(error.RetainedReadSequenceMismatch, owner.authorizeRankedGraphKeys(scope, token, connection, a, keys));
                try std.testing.expectEqual(1, fixture.binds);
                var observed = try remote.component(a, 0);
                defer observed.deinit();
            }
            // Restrict the token even when the backing provider also
            // implements scans, snapshots and graph traversal.
            {
                var active_route = route;
                const realm: [32]u8 = @splat('a');
                active_route.metadata_incarnation = realm;
                active_route.statement_timeline = try @import("antfly_local_sources").common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1);
                peer.local.source.route_fence = active_route;
                const restricted = (try owner.captureFor(scope, 8, active_route, "rows", deadline, true)).?;
                defer registry.close(restricted, scope) catch unreachable;
                const remote_fence = (try Client.captureFor(a, transport, "http://peer", "rows", active_route, 5, null, true)).?;
                defer remote_fence.deinit();
                try remote_fence.validate();
                try std.testing.expectEqual(0, fixture.published_captures);
                try std.testing.expectError(error.InvalidRetainedReadQuery, peer.local.publishedPinRoute());
                peer.local.source.remote_published_prefix = true;
                // The old exported publication and unknown controls must
                // fail before reserving an apply fence on a capable owner.
                const before_invalid = registry.sequence;
                for ([_]u64{ 32, 4, std.math.maxInt(u64) }) |control| {
                    try std.testing.expectError(error.InvalidRetainedReadQuery, Peer.rpc.execute(a, peer.local, scope, "rows", .{
                        .operation = .ranked_fence,
                        .connection = 9,
                        .schema_version = scope.schema_version,
                        .sequence = control,
                    }));
                }
                try std.testing.expectEqual(before_invalid, registry.sequence);
                // An unrecognized echo is never a busy retry. Reclaim the
                // unknown token through its scoped connection.
                peer.stale_fence_reply = true;
                const before_stale = fixture.captures_closed;
                try std.testing.expectError(error.InvalidRetainedReadResponse, Client.captureFor(a, transport, "http://peer", "rows", active_route, 5, null, true));
                try std.testing.expectEqual(before_stale + 1, fixture.captures_closed);
                peer.stale_fence_reply = false;
                const statement_id = std.math.maxInt(u128);
                var negotiated = try Client.Ranked.prepare(a, transport, "http://peer", "rows", active_route, 5, payload, deadline, null, null, .published, statement_id);
                defer negotiated.deinit();
                try std.testing.expectEqual(statement_id, peer.last_statement);
                try std.testing.expect(negotiated.mode == .published);
                // Neither direction can exchange the prepared mode, even
                // against a route that currently permits both operations.
                const token = negotiated.client.token;
                try std.testing.expectError(error.RetainedReadSequenceMismatch, peer.local.pinRanked(scope, token, token, .fenced));
                {
                    const other = try peer.local.prepareRanked(scope, 9, "rows", payload, deadline, .fenced);
                    defer registry.close(other, scope) catch unreachable;
                    try std.testing.expectError(error.RetainedReadSequenceMismatch, peer.local.pinPublished(scope, other, 9, deadline));
                }
                const released = fixture.captures_closed;
                const before_published = fixture.fence_validations;
                try std.testing.expectError(error.RetainedReadScopeChanged, peer.local.pinPublished(scope, negotiated.client.token, negotiated.client.connection ^ 1, deadline));
                try std.testing.expectEqual(0, fixture.published_captures);
                // A lost leader before capture must release the provisional
                // slot without publishing a fence or poisoning the ranked lease.
                {
                    const rpc = Peer.rpc;
                    const next = registry.sequence + 1;
                    fixture.displace_published = true;
                    try std.testing.expectError(error.PublishedOwnerDisplaced, rpc.execute(a, peer.local, scope, "rows", .{
                        .operation = .ranked_pin,
                        .ranked_v1 = .published,
                        .token = negotiated.client.token,
                        .connection = negotiated.client.connection,
                        .schema_version = scope.schema_version,
                        .lease_ms = 1000,
                    }));
                    try std.testing.expect(!fixture.displace_published);
                    try std.testing.expectEqual(next, registry.sequence);
                    for (registry.slots) |slot| if (slot.entry) |live|
                        try std.testing.expect(live.token.sequence != next);
                    try std.testing.expectEqual(released, fixture.captures_closed);
                    var retry = try registry.borrow(negotiated.client.token, scope, .ranked, time.monotonicNs());
                    defer retry.deinit();
                    const ready: *Owner.Ranked = @ptrCast(@alignCast(retry.resource.ptr));
                    try std.testing.expect(ready.read == null);
                }
                // A failed pin must release the short fence immediately.
                {
                    var borrowed = try registry.borrow(negotiated.client.token, scope, .ranked, time.monotonicNs());
                    const state: *Owner.Ranked = @ptrCast(@alignCast(borrowed.resource.ptr));
                    const limit = state.budget.limit;
                    state.budget.limit = state.budget.live;
                    borrowed.deinit();
                    try std.testing.expectError(error.RetainedReadAdmissionExceeded, peer.local.pinPublished(scope, negotiated.client.token, negotiated.client.connection, deadline));
                    try std.testing.expectEqual(released + 1, fixture.captures_closed);
                    var retry = try registry.borrow(negotiated.client.token, scope, .ranked, time.monotonicNs());
                    defer retry.deinit();
                    const ready: *Owner.Ranked = @ptrCast(@alignCast(retry.resource.ptr));
                    try std.testing.expect(ready.read == null);
                    ready.budget.limit = limit;
                    // The retained proof can finish right at the admission
                    // deadline with the prepared reader still alive.
                    const at = time.monotonicNs();
                    try Owner.validatePin(&retry, at + 1, at);
                    try std.testing.expectError(error.DeadlineExceeded, Owner.validatePin(&retry, at, at));
                    try Owner.validatePin(&retry, null, at);
                    try std.testing.expect(ready.read == null);
                }
                // A failed retained proof must leave the negotiated lease
                // unpinned and release both the fence and the rejected reader.
                fixture.admission_lineage = active_route.statement_timeline.?.lineage;
                fixture.lose_authority = true;
                const before_rejection = fixture.ranked_closed;
                try std.testing.expectError(error.SqlRelationOwnerChanged, peer.local.pinPublished(scope, negotiated.client.token, negotiated.client.connection, deadline));
                try std.testing.expectEqual(before_rejection + 1, fixture.ranked_closed);
                try std.testing.expectEqual(released + 2, fixture.captures_closed);
                fixture.lose_authority = false;
                try negotiated.pinPublished();
                try std.testing.expectEqual(released + 3, fixture.captures_closed);
                try std.testing.expectEqual(3, fixture.published_captures);
                try std.testing.expectEqual(2, fixture.admissions);
                try std.testing.expectEqual(before_published, fixture.fence_validations);
                try negotiated.validateCurrent();
                try std.testing.expectEqual(statement_id, peer.last_statement);
                try std.testing.expectError(error.RetainedReadSequenceMismatch, negotiated.pinPublished());
                try std.testing.expectError(error.InvalidRetainedReadQuery, owner.captureSnapshot(scope, restricted, 8, deadline));
                try std.testing.expectError(error.InvalidRetainedReadQuery, owner.open(scope, restricted, 8, "", "", .{}, deadline));
            }
            try std.testing.expectEqual(5, fixture.ranked_closed);
            // Disconnect after the native callback's last cancellation
            // check. The ranked lease must still reject publication and
            // reclaim both the short fence and its unpublished reader.
            const pending = try peer.local.prepareRanked(scope, 2, "rows", payload, deadline, .published);
            const before_disconnect = fixture.captures_closed;
            fixture.revoke = .{ .registry = &registry, .scope = scope };
            try std.testing.expectError(error.RetainedReadExpired, peer.local.pinPublished(scope, pending, 2, deadline));
            try std.testing.expectEqual(before_disconnect + 1, fixture.captures_closed);
            try std.testing.expectEqual(6, fixture.ranked_closed);
            try std.testing.expectError(error.RetainedReadNotFound, registry.borrow(pending, scope, .ranked, time.monotonicNs()));
            fixture.revoke = null;

            // The same prepared token must remain unpinned after each
            // rejection. Expire just the short lease during native pinning.
            const probe_token = try peer.local.prepareRanked(scope, 3, "rows", payload, deadline, .published);
            defer registry.close(probe_token, scope) catch unreachable;
            const before_fences = fixture.fence_validations;
            const before_captures = fixture.captures_closed;
            const before_readers = fixture.ranked_closed;
            fixture.expire_short = .{ .registry = &registry, .at = deadline - 1 };
            try std.testing.expectError(error.RetainedReadExpired, peer.local.pinPublished(scope, probe_token, 3, deadline - 1));
            fixture.expire_short = null;
            const expected_lineage = fixture.admission_lineage.?;
            fixture.admission_lineage = null;
            try std.testing.expectError(error.CatalogGenerationChanged, peer.local.pinPublished(scope, probe_token, 3, deadline));
            var wrong = expected_lineage;
            wrong[0] ^= 1;
            fixture.admission_lineage = wrong;
            try std.testing.expectError(error.CatalogGenerationChanged, peer.local.pinPublished(scope, probe_token, 3, deadline));
            fixture.admission_lineage = expected_lineage;
            fixture.policy_changed = true;
            try std.testing.expectError(error.RowPolicyCatalogChanged, peer.local.pinPublished(scope, probe_token, 3, deadline));
            try std.testing.expectEqual(before_fences, fixture.fence_validations);
            try std.testing.expectEqual(before_captures + 4, fixture.captures_closed);
            try std.testing.expectEqual(before_readers + 4, fixture.ranked_closed);

            // A matching window alone cannot certify an older provider.
            // Its frozen proof and retained policy must both succeed.
            fixture.legacy = true;
            fixture.reject_frozen = true;
            try std.testing.expectError(error.ReadUnavailable, peer.local.pinPublished(scope, probe_token, 3, deadline));
            fixture.reject_frozen = false;
            try std.testing.expectError(error.RowPolicyCatalogChanged, peer.local.pinPublished(scope, probe_token, 3, deadline));
            fixture.policy_changed = false;
            _ = try peer.local.pinPublished(scope, probe_token, 3, deadline);
            try std.testing.expectEqual(before_fences + 3, fixture.fence_validations);
            try std.testing.expectEqual(before_captures + 7, fixture.captures_closed);
            try std.testing.expectEqual(before_readers + 6, fixture.ranked_closed);

            // The policy can change after native decisions have been read.
            // A failed delivery consumes the attempt before any subsequent bind.
            var graph_fixture: Fixture = .{};
            var graph_registry = try registry_mod.Registry.init(a, std.testing.io, 2, 2, 2, 10 * std.time.ns_per_s);
            defer graph_registry.deinit();
            var graph_owner = owner;
            graph_owner.registry = &graph_registry;
            graph_owner.source.ptr = &graph_fixture;
            var delivery: DeliveryProbe = .{
                .scope = scope,
                .connection = 2,
                .registry = &graph_registry,
                .stage = .change_policy,
                .policy_changed = &graph_fixture.policy_changed,
            };
            graph_fixture.delivery = &delivery;
            const until = time.monotonicNs() + 5 * std.time.ns_per_s;
            const graph_cursor = try graph_owner.prepareRanked(scope, 2, "rows", payload, until, .scoped);
            {
                const fence = (try graph_owner.capture(scope, 1, route, "rows", until)).?;
                defer graph_registry.close(fence, scope) catch unreachable;
                _ = try graph_owner.pinRanked(scope, graph_cursor, fence, .scoped);
            }
            try std.testing.expectError(error.RowPolicyCatalogChanged, graph_owner.authorizeRankedGraphKeys(scope, graph_cursor, 2, delivery.allocator(), &.{"allowed"}));
            try std.testing.expect(delivery.encoding and graph_fixture.policy_changed);
            graph_fixture.policy_changed = false;
            try std.testing.expectError(error.RetainedReadSequenceMismatch, graph_owner.bindRankedScope(scope, graph_cursor, resolved));
            try graph_registry.close(graph_cursor, scope);
            try std.testing.expectEqual(1, graph_fixture.ranked_closed);
        }

        test "retained read owner expiry runtime joins maintenance before freeing registry" {
            const runtime = try Runtime.create(std.testing.allocator, std.testing.io, 1, 8, 4, std.time.ns_per_s);
            runtime.deinit();
        }
    };
}
