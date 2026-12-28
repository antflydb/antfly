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

//! Private service-authenticated retained read protocol. Never expose this
//! protocol through public SQL routing: the coordinator owns user authorization
//! and supplies the already-authorized row policy on open. Owner credentials
//! are reauthenticated for every operation, including close and paging.
const std = @import("std");
const owner_mod = @import("retained_read_owner.zig");
const registry = @import("../storage/retained_read_registry.zig");
const types = @import("antfly_local_sources").storage_db_types;
const reads = @import("antfly_local_sources").api_table_read_source;
const time = @import("antfly_platform").time;

pub const max_request_bytes = 4 << 20;

/// SQL validation keeps its public diagnostic; operational failures retain
/// the shared runtime class instead of becoming an unknown SQL/internal error.
pub fn normalizationFailureHttpStatus(err: anyerror) u16 {
    const diagnostic = @import("antfly_local_sources").sql_errors.describe(err);
    if (!std.mem.eql(u8, diagnostic.code, "XX000")) return diagnostic.httpStatus();
    const errors = @import("antfly_runtime_abi").error_abi;
    const code = std.enums.fromInt(errors.Code, errors.statusFromError(err).code) orelse return 500;
    return switch (code) {
        .invalid_argument => 400,
        .not_found => 404,
        .already_exists, .conflict => 409,
        .unauthorized => 401,
        .forbidden => 403,
        .unavailable, .retryable => 503,
        .timeout => 504,
        .cancelled => 408,
        .unsupported => 501,
        .ok, .out_of_memory, .corrupt, .internal => 500,
    };
}

test "retained read admission is independent of RLS primary lookup and fails closed without a barrier" {
    const Fake = struct {
        admissions: usize = 0,
        raw_reads: usize = 0,
        fn admit(raw: *anyopaque, _: std.mem.Allocator, route: @import("../metadata/api.zig").CatalogRouteFence, group: u64, table: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(route.route.group_id, group);
            try std.testing.expectEqualStrings("rows", table);
            self.admissions += 1;
        }
        fn lookup(raw: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: types.LookupOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.LookupResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.raw_reads += 1;
            return error.RowPolicyAuthenticationRequired;
        }
    };
    const a = std.testing.allocator;
    var fixture: Fake = .{};
    var resources = try registry.Registry.init(a, std.testing.io, 1, 8, 8, std.time.ns_per_s);
    defer resources.deinit();
    var owner: owner_mod.Owner = .{ .registry = &resources, .source = .{
        .ptr = &fixture,
        .route_fence = .{
            .metadata_group_id = 1,
            .catalog_revision = 1,
            .table_id = 2,
            .topology_epoch = 4,
            .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } },
        },
        .vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined, .admit_statement_read_group_local_routed = Fake.admit },
    } };
    const scope: registry.Scope = .{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 0 };
    const response = try execute(a, owner, scope, "rows", .{ .operation = .admit, .schema_version = 0 });
    defer a.free(response);
    try std.testing.expectEqual(@as(usize, 1), fixture.admissions);
    try std.testing.expectEqual(@as(usize, 0), fixture.raw_reads);
    owner.source.vtable = &.{ .lookup = Fake.lookup, .scan = undefined, .query = undefined };
    try std.testing.expectError(error.SqlStatementSnapshotRequired, execute(a, owner, scope, "rows", .{ .operation = .admit, .schema_version = 0 }));
    try std.testing.expectEqual(@as(usize, 0), fixture.raw_reads);
}

pub const max_response_bytes = 32 << 20;
pub const max_lease_ms: u32 = 30_000;
const GraphRead = @import("antfly_local_sources").storage_statement_read_fence.RetainedGraphRead;
pub const GraphRequest = struct {
    index: []const u8,
    key: []const u8,
    edge_types: []const []const u8 = &.{},
    direction: GraphRead.graph.EdgeDirection = .out,
    cursor: ?GraphRead.graph.EdgeScanCursor = null,
    limits: GraphRead.graph.EdgePageLimits = .{ .max_edges = 128, .max_owned_bytes = 4 << 20 },
};
/// Stable graph-owner failures cross retained transport without becoming a
/// cursor restart. Both ingress and the client consume this one vocabulary.
pub const graph_errors = std.StaticStringMap(anyerror).initComptime(.{
    .{ "CypherAnchorBudgetExceeded", error.CypherAnchorBudgetExceeded },
    .{ "CypherEdgeBudgetExceeded", error.CypherEdgeBudgetExceeded },
    .{ "CypherStateBudgetExceeded", error.CypherStateBudgetExceeded },
    .{ "CypherMemoryBudgetExceeded", error.CypherMemoryBudgetExceeded },
    .{ "CypherResponseTooLarge", error.CypherResponseTooLarge },
    .{ "CypherTypeMismatch", error.CypherTypeMismatch },
    .{ "CypherInvalidPropertyValue", error.CypherInvalidPropertyValue },
    .{ "CypherNumericOverflow", error.CypherNumericOverflow },
    .{ "CypherValueDepthExceeded", error.CypherValueDepthExceeded },
    .{ "CypherLabelPredicateMismatch", error.CypherLabelPredicateMismatch },
    .{ "CypherInvalidDocument", error.CypherInvalidDocument },
    .{ "CypherInvalidRelationshipMetadata", error.CypherInvalidRelationshipMetadata },
    .{ "CypherRowPolicyUnsupported", error.CypherRowPolicyUnsupported },
    .{ "CypherSearchUnavailable", error.CypherSearchUnavailable },
    .{ "CypherSnapshotRequired", error.CypherSnapshotRequired },
    .{ "CypherSnapshotNotReady", error.CypherSnapshotNotReady },
    .{ "EnrichmentRetryInProgress", error.EnrichmentRetryInProgress },
    .{ "RowPolicyDenied", error.RowPolicyDenied },
    .{ "RowPolicyAuthenticationRequired", error.RowPolicyAuthenticationRequired },
    .{ "RowPolicyCatalogChanged", error.RowPolicyCatalogChanged },
    .{ "CatalogGenerationChanged", error.CatalogGenerationChanged },
    .{ "SchemaVersionChanged", error.SchemaVersionChanged },
    .{ "Forbidden", error.Forbidden },
    .{ "Canceled", error.Canceled },
    .{ "DeadlineExceeded", error.DeadlineExceeded },
});

pub fn errorStatus(err: anyerror) u16 {
    if (graph_errors.has(@errorName(err))) return @import("graph_execution.zig").httpStatus(err);
    return switch (err) {
        error.InvalidRetainedReadLease, error.InvalidRetainedReadToken, error.InvalidRetainedReadQuery, error.InvalidRetainedReadPageLimit => 400,
        error.RetainedReadAdmissionExceeded, error.RetainedReadBusy => 429,
        error.RetainedReadNotFound, error.RetainedReadExpired, error.RetainedReadScopeChanged, error.RetainedReadSequenceMismatch, error.SqlRangeTrackingRequired, error.VersionConflict => 409,
        else => 503,
    };
}

pub const Request = struct {
    operation: enum { admit, capture, validate, snapshot, open, open_snapshot, open_frozen, next, normalize, range_proofs, close, cancel, renew_snapshot, graph_page, graph_snapshot, graph_invoke, admit_graph, graph_open, ranked_prepare, ranked_pin, ranked_stats, ranked_search, ranked_temporal, ranked_validate, ranked_align, ranked_placement, ranked_background, ranked_fence, ranked_bind_scope, ranked_graph_keys },
    ranked_scope: ?owner_mod.Owner.RankedScope = null,
    ranked_units: ?owner_mod.Owner.UnitBatch = null,
    ranked_graph_keys: ?[]const []const u8 = null,
    ranked_body: ?[]const u8 = null,
    ranked_capture: ?registry.Token = null,
    ranked_component: ?usize = null,
    temporal_shards: ?[]const u8 = null,
    ranked_lists: ?[]const @FieldType(types.SearchRequest, "distributed_text_stats") = null,
    schema_version: u32,
    frozen: ?reads.FrozenBinding = null,
    graph_indexes: []const []const u8 = &.{},
    graph_page_request: ?GraphRequest = null,
    graph: ?@import("antfly_local_sources").storage_statement_read_fence.GraphInput = null,
    graph_body: []const u8 = "",
    graph_table: []const u8 = "",
    token: ?registry.Token = null,
    connection: u128 = 0,
    lease_ms: u32 = 5000,
    sequence: u64 = 0,
    limit: u32 = 128,
    from: []const u8 = "",
    to: []const u8 = "",
    query: ?types.RelationalRowQuery = null,
    filter_query_json: []const u8 = "",
    inclusive_from: bool = false,
    exclusive_to: bool = false,
    sql_document_preimage: bool = false,
    include_content_hashes: bool = false,
    include_range_proofs: bool = false,
    privacy_policy_version: ?[64]u8 = null,
    required_sql_indexes: @FieldType(types.ScanOptions, "required_sql_indexes") = &.{},
    row_policy_principal_proof: []const u8 = "",
    row_policy_database: []const u8 = "",
    writes: []const types.BatchWrite = &.{},

    // v0.3 owners reject unknown fields. Send each newer query option only
    // when the caller uses it, so its semantics still require a capable owner.
    fn writeQuery(query: types.RelationalRowQuery, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(types.RelationalRowQuery).@"struct".field_names) |field| {
            const omit = if (comptime std.mem.eql(u8, field, "text_filter"))
                query.text_filter == null
            else if (comptime std.mem.eql(u8, field, "tenant_vector"))
                query.tenant_vector == null
            else if (comptime std.mem.eql(u8, field, "require_normalized_visibility"))
                !query.require_normalized_visibility
            else if (comptime std.mem.eql(u8, field, "normalization_transaction_micros"))
                query.normalization_transaction_micros == null
            else if (comptime std.mem.eql(u8, field, "expression_equalities"))
                query.expression_equalities.len == 0
            else
                false;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(@field(query, field));
            }
        }
        try writer.endObject();
    }

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const omit = (comptime std.mem.startsWith(u8, field, "ranked_")) and @field(self, field) == null or ((comptime std.mem.eql(u8, field, "frozen")) and self.frozen == null) or (comptime std.mem.eql(u8, field, "graph_indexes")) and self.graph_indexes.len == 0 or
                (comptime std.mem.eql(u8, field, "graph")) and self.graph == null or
                (comptime std.mem.eql(u8, field, "graph_page_request")) and self.graph_page_request == null or
                (comptime std.mem.eql(u8, field, "required_sql_indexes")) and self.required_sql_indexes.len == 0;
            if (!omit) {
                try writer.objectField(field);
                if (comptime std.mem.eql(u8, field, "query")) {
                    if (self.query) |query| try writeQuery(query, writer) else try writer.write(null);
                } else try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

const native_page = @import("retained_read_page.zig");

// ranked_prepare has no page sequence. Its sequence slot advertises
// available operations. Timeline routes require a logical window.
pub const ranked_placement_capability: u64 = 1;
pub const ranked_background_capability: u64 = 2;
pub const ranked_window_capability: u64 = 4;
// Echo this bit only for a preparation that reserved a one-shot bind.
pub const ranked_scope_capability: u64 = 8;
pub const ranked_graph_keys_capability: u64 = 16;
pub const ranked_published_capability: u64 = 32;
// Only independent logical cuts can release the fence before the reply.
pub const ranked_local_pin_capability: u64 = 64;

/// Only these operations take the independent published-owner proof. Ordinary
/// captures and pins that reference an existing fence cannot rediscover an owner.
pub fn requestsPublishedProof(input: Request) bool {
    if (input.connection == 0 or input.lease_ms > 5000) return false;
    if (input.operation == .ranked_fence) return input.sequence == ranked_published_capability and input.ranked_capture == null;
    return localPublishedPin(input) catch false;
}

fn localPublishedPin(input: Request) !bool {
    if (input.operation == .ranked_pin and input.sequence & ranked_local_pin_capability != 0) {
        if (input.sequence != (ranked_window_capability | ranked_local_pin_capability) or
            input.ranked_capture != null or input.connection == 0) return error.InvalidRetainedReadQuery;
        if (input.lease_ms > 5000) return error.InvalidRetainedReadLease;
        return true;
    }
    if ((input.operation == .ranked_pin) != (input.ranked_capture != null)) return error.InvalidRetainedReadQuery;
    if (input.operation == .ranked_pin and input.sequence != 0 and input.sequence != ranked_window_capability)
        return error.InvalidRetainedReadQuery;
    return false;
}

test "retained read client search cohort disambiguates published pins from exported fences" {
    var request = Request{ .operation = .ranked_pin, .connection = 1, .schema_version = 5, .sequence = ranked_local_pin_capability | ranked_window_capability };
    try std.testing.expect(try localPublishedPin(request));
    request.lease_ms = 5001;
    try std.testing.expectError(error.InvalidRetainedReadLease, localPublishedPin(request));
    request.lease_ms = 1;
    request.connection = 0;
    try std.testing.expectError(error.InvalidRetainedReadQuery, localPublishedPin(request));
    request.connection = 1;
    request.sequence = ranked_local_pin_capability;
    try std.testing.expectError(error.InvalidRetainedReadQuery, localPublishedPin(request));
    request.sequence |= ranked_window_capability;
    request.ranked_capture = .{ .incarnation = 1, .sequence = 2, .slot = 3 };
    try std.testing.expectError(error.InvalidRetainedReadQuery, localPublishedPin(request));
    request.sequence = ranked_window_capability;
    try std.testing.expect(!try localPublishedPin(request));
    request.sequence |= ranked_scope_capability;
    try std.testing.expectError(error.InvalidRetainedReadQuery, localPublishedPin(request));
    request.sequence = 0;
    try std.testing.expect(!try localPublishedPin(request));

    // An incompatible coordinator must fail before borrowing either token.
    const a = std.testing.allocator;
    var resources = try registry.Registry.init(a, std.testing.io, 1, 2, 2, std.time.ns_per_s);
    defer resources.deinit();
    const realm: [32]u8 = @splat('a');
    const owner: owner_mod.Owner = .{ .registry = &resources, .source = .{
        .ptr = &resources,
        .route_fence = .{
            .metadata_group_id = 1,
            .metadata_incarnation = realm,
            .catalog_revision = 1,
            .table_id = 2,
            .topology_epoch = 4,
            .route = .{ .group_id = 3, .range_id = 3, .identity_namespace = .{ .table_id = 2, .shard_id = 3, .range_id = 3 } },
            .statement_timeline = try @import("antfly_local_sources").common_topology_records.TableRecord.StatementTimeline.derive(realm, 2, 1),
        },
        .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined },
    } };
    const scope: registry.Scope = .{ .principal = @splat(1), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = request.schema_version };
    request.token = .{ .incarnation = 1, .sequence = 1, .slot = 0 };
    try std.testing.expectError(error.RetainedReadScopeChanged, execute(a, owner, scope, "rows", request));
    request.sequence = ranked_window_capability;
    try std.testing.expectError(error.RetainedReadNotFound, execute(a, owner, scope, "rows", request));
    request.ranked_capture = null;
    try std.testing.expectError(error.InvalidRetainedReadQuery, localPublishedPin(request));
}

pub const GraphDecisions = struct {
    token: registry.Token,
    allowed: []const bool,
};

fn rankedReply(alloc: std.mem.Allocator, revision: owner_mod.Owner.RankedRevision, lineage: ?[16]u8, local_pin: bool) ![]u8 {
    // pinPublished verifies its own timeline before releasing the short
    // fence. An exported fence must prove the same route at handoff.
    if (!local_pin) {
        const observed: ?[16]u8 = if (revision.visibility_window) |window| window.lineage else null;
        if (!std.meta.eql(lineage, observed)) return error.RetainedReadScopeChanged;
    }
    return encode(alloc, .{ .ranked_revision = revision, .sequence = if (local_pin) ranked_local_pin_capability else 0 });
}

test "retained read client search cohort binds exported ranked windows to the catalog lineage" {
    const a = std.testing.allocator;
    const clock = @import("antfly_local_sources").storage_statement_read_fence.timeline;
    const rev = owner_mod.Owner.RankedRevision{
        .schema_version = 3,
        .read_revision = 17,
        .target_revision = 19,
        .identity_generation = 12,
        .range_digest = @splat(1),
        .sequence_domain = @splat(2),
        .visibility_window = clock.Window.init(@splat(1), @splat(2), try clock.Interval.point(try clock.Time.tick(100).next()), 2, 3),
    };
    const lineage = rev.visibility_window.?.lineage;
    try std.testing.expectError(error.RetainedReadScopeChanged, rankedReply(a, rev, null, false));
    try std.testing.expectError(error.RetainedReadScopeChanged, rankedReply(a, rev, @as([16]u8, @splat(3)), false));
    var physical = rev;
    physical.visibility_window = null;
    try std.testing.expectError(error.RetainedReadScopeChanged, rankedReply(a, physical, lineage, false));
    const bytes = try rankedReply(a, physical, null, false);
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, "visibility_window") == null);

    var empty = rev;
    empty.visibility_window.?.since = @splat(0);
    empty.visibility_window.?.upper = @splat(0);
    for ([_]owner_mod.Owner.RankedRevision{ rev, empty }) |expected| {
        const encoded = try rankedReply(a, expected, lineage, false);
        defer a.free(encoded);
        var parsed = try std.json.parseFromSlice(Response, a, encoded, .{});
        defer parsed.deinit();
        try std.testing.expectEqualDeep(expected, parsed.value.ranked_revision.?);
    }
}

pub const Response = struct {
    ranked_revision: ?owner_mod.Owner.RankedRevision = null,
    graph_page: ?GraphRead.Page = null,
    text_filter_digest: ?[32]u8 = null,
    required_indexes_digest: ?[32]u8 = null,
    range_proofs: []const @import("antfly_local_sources").storage_range_protection.Proof = &.{},
    token: ?registry.Token = null,
    busy: bool = false,
    sequence: u64 = 0,
    // Released peers include an empty rows array on JSON control replies.
    rows: [0]std.json.Value = .{},
    after: ?[]const u8 = null,
    writes: []const types.BatchWrite = &.{},

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |field| {
            const omit = (comptime std.mem.eql(u8, field, "ranked_revision")) and self.ranked_revision == null or (comptime std.mem.eql(u8, field, "graph_page")) and self.graph_page == null or
                (comptime std.mem.eql(u8, field, "text_filter_digest")) and self.text_filter_digest == null or
                (comptime std.mem.eql(u8, field, "required_indexes_digest")) and self.required_indexes_digest == null;
            if (!omit) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

/// Scope is constructed by authenticated ingress, never deserialized from a
/// request. Body schema identity is only a requested epoch; native open checks
/// it against the pinned schema before a cursor can be created.
pub fn execute(alloc: std.mem.Allocator, owner: owner_mod.Owner, scope: registry.Scope, table: []const u8, input: Request) ![]u8 {
    if ((input.operation == .open_frozen) != (input.frozen != null)) return error.InvalidRetainedReadQuery;
    if (input.operation != .open and input.required_sql_indexes.len != 0) return error.InvalidRetainedReadQuery;
    if (input.operation != .ranked_temporal and input.temporal_shards != null) return error.InvalidRetainedReadQuery;
    if (input.ranked_units != null and (input.operation != .ranked_search or input.connection == 0)) return error.InvalidRetainedReadQuery;
    // Reuse the existing body slot to preserve the strict legacy wire shape.
    // A null background body requests the pinned analyzer recipe.
    const local_pin = try localPublishedPin(input);
    if ((input.operation != .ranked_background and (input.operation == .ranked_prepare) != (input.ranked_body != null)) or
        (input.operation == .ranked_bind_scope) != (input.ranked_scope != null) or
        (input.operation == .ranked_graph_keys) != (input.ranked_graph_keys != null) or
        (input.operation == .ranked_stats) != (input.ranked_component != null) or
        (input.operation == .ranked_search) != (input.ranked_lists != null)) return error.InvalidRetainedReadQuery;
    if (input.schema_version != scope.schema_version) return error.RetainedReadScopeChanged;
    if (input.lease_ms == 0 or input.lease_ms > max_lease_ms) return error.InvalidRetainedReadLease;
    const deadline = time.monotonicNs() +| @as(u64, input.lease_ms) * std.time.ns_per_ms;
    switch (input.operation) {
        .cancel => {
            if (input.connection == 0) return error.InvalidRetainedReadToken;
            owner.registry.disconnectScoped(scope, input.connection);
            return encode(alloc, .{});
        },
        .admit => {
            // This establishes only quorum/topology readiness. Row-policy
            // proofs belong to open; admission must never perform a raw read.
            try owner.source.admitStatementReadGroupLocal(alloc, scope.group_id, table);
            return encode(alloc, .{});
        },
        .admit_graph => {
            // A bounded point probe establishes the owner read-index barrier
            // without retaining any mutation fence or row data.
            if (try owner.source.lookupGroupLocal(alloc, scope.group_id, table, "", .{ .cypher_prepare = input.operation == .admit_graph, .execution_deadline_ns = deadline }, .read_index)) |value| {
                var found = value;
                found.deinit(alloc);
            }
            return encode(alloc, .{});
        },
        .capture, .ranked_fence => {
            if (!owner.source.remote_statement_fences_safe) return error.SqlStatementSnapshotRequired;
            // Mutation freeze has a shorter safety ceiling than read snapshots.
            if (input.lease_ms > 5000) return error.InvalidRetainedReadLease;
            const route = owner.source.route_fence orelse return error.CatalogRouteFenceRequired;
            const published = input.sequence == ranked_published_capability;
            if (input.sequence != 0 and (!published or input.operation != .ranked_fence)) return error.InvalidRetainedReadQuery;
            const token = try owner.captureRankedMode(scope, input.connection, route, table, deadline, input.operation == .ranked_fence, published);
            errdefer if (token) |value| owner.registry.close(value, scope) catch {};
            return encode(alloc, .{ .token = token, .busy = token == null, .sequence = input.sequence });
        },
        .validate => {
            try owner.validateCapture(scope, input.token orelse return error.InvalidRetainedReadToken);
            return encode(alloc, .{});
        },
        .snapshot => {
            const token = try owner.captureSnapshotWithGraphs(scope, input.token orelse return error.InvalidRetainedReadToken, input.connection, deadline, input.graph_indexes);
            errdefer owner.registry.close(token, scope) catch {};
            return encode(alloc, .{ .token = token });
        },
        .graph_page => {
            const graph = input.graph_page_request orelse return error.InvalidRetainedReadQuery;
            var page = try owner.graphPage(alloc, scope, input.token orelse return error.InvalidRetainedReadToken, .{
                .index = graph.index,
                .key = graph.key,
                .edge_types = graph.edge_types,
                .direction = graph.direction,
                .cursor = graph.cursor,
                .limits = graph.limits,
                .execution_deadline_ns = deadline,
            });
            defer page.deinit(alloc);
            return encode(alloc, .{ .graph_page = page });
        },
        .renew_snapshot => {
            // Build the acknowledgement before mutation: allocation failure
            // must not extend a lease the caller could not observe. No native
            // work or cursor advancement is replayed by this operation.
            const response = try encode(alloc, .{});
            errdefer alloc.free(response);
            try owner.registry.renewSnapshot(input.token orelse return error.InvalidRetainedReadToken, scope, input.connection, time.monotonicNs(), deadline);
            return response;
        },
        .ranked_align => {
            const revision = try owner.alignRanked(scope, input.token orelse return error.InvalidRetainedReadToken);
            return encode(alloc, .{ .ranked_revision = revision });
        },
        .ranked_placement => {
            const placement = try owner.rankedPlacement(scope, input.token orelse return error.InvalidRetainedReadToken);
            return std.json.Stringify.valueAlloc(alloc, placement, .{});
        },
        .ranked_validate => {
            try owner.validateRanked(scope, input.token orelse return error.InvalidRetainedReadToken);
            return encode(alloc, .{});
        },
        .ranked_prepare => {
            if (input.sequence != 0 and input.sequence != ranked_scope_capability) return error.InvalidRetainedReadQuery;
            const token = try owner.prepareRankedFor(scope, input.connection, table, input.ranked_body.?, deadline, input.sequence == ranked_scope_capability);
            errdefer owner.registry.close(token, scope) catch {};
            const graph_keys: u64 = if (input.sequence == ranked_scope_capability) ranked_graph_keys_capability else 0;
            const published: u64 = if (owner.source.remote_published_prefix) ranked_published_capability else 0;
            const local: u64 = if (published != 0 and owner.source.remote_statement_fences_safe and input.sequence == 0) ranked_local_pin_capability else 0;
            return encode(alloc, .{ .token = token, .sequence = ranked_placement_capability | ranked_background_capability | ranked_window_capability | input.sequence | graph_keys | published | local });
        },
        .ranked_graph_keys => {
            const token = input.token orelse return error.InvalidRetainedReadToken;
            const allowed = try owner.authorizeRankedGraphKeys(scope, token, input.connection, alloc, input.ranked_graph_keys.?);
            defer alloc.free(allowed);
            return std.json.Stringify.valueAlloc(alloc, GraphDecisions{ .token = token, .allowed = allowed }, .{});
        },
        .ranked_bind_scope => {
            try owner.bindRankedScope(scope, input.token orelse return error.InvalidRetainedReadToken, input.ranked_scope.?);
            return encode(alloc, .{ .sequence = ranked_scope_capability });
        },
        .ranked_pin => {
            const token = input.token orelse return error.InvalidRetainedReadToken;
            const route = owner.source.route_fence orelse return error.CatalogRouteFenceRequired;
            const lineage: ?[16]u8 = if (route.statement_timeline) |timeline| timeline.lineage else null;
            if (lineage != null and input.sequence == 0) return error.RetainedReadScopeChanged;
            const revision = if (local_pin)
                try owner.pinPublished(scope, token, input.connection, deadline)
            else
                try owner.pinRanked(scope, token, input.ranked_capture.?);
            errdefer owner.registry.close(token, scope) catch {};
            return rankedReply(alloc, revision, lineage, local_pin);
        },
        .ranked_stats, .ranked_search, .ranked_temporal, .ranked_background => {
            const token = input.token orelse return error.InvalidRetainedReadToken;
            var budget: @import("antfly_local_sources").sql_memory_budget = .{ .backing = alloc, .limit = max_response_bytes };
            return (switch (input.operation) {
                .ranked_temporal => owner.rankedTemporal(scope, token, budget.allocator(), input.temporal_shards),
                .ranked_background => owner.rankedBackground(scope, token, budget.allocator(), input.ranked_body),
                .ranked_stats => owner.rankedStats(scope, token, budget.allocator(), input.ranked_component.?),
                .ranked_search => if (input.ranked_units) |batch|
                    owner.rankedUnits(scope, token, input.connection, budget.allocator(), input.ranked_lists.?, batch)
                else
                    owner.rankedSearch(scope, token, budget.allocator(), input.ranked_lists.?),
                else => unreachable,
            }) catch |err| {
                if (budget.exhausted) return error.RetainedReadPageTooLarge;
                return err;
            };
        },
        .graph_snapshot => {
            const graph = input.graph orelse return error.InvalidRetainedReadQuery;
            if (!std.mem.eql(u8, graph.table, table)) return error.RetainedReadScopeChanged;
            const token = try owner.captureGraph(scope, input.token orelse return error.InvalidRetainedReadToken, input.connection, graph, deadline);
            errdefer owner.registry.close(token, scope) catch {};
            return encode(alloc, .{ .token = token });
        },
        .graph_invoke => return owner.invokeGraph(scope, input.token orelse return error.InvalidRetainedReadToken, alloc, input.graph_body),
        .open => {
            const opened = try owner.openQualified(scope, input.token orelse return error.InvalidRetainedReadToken, input.connection, input.from, input.to, .{
                .required_sql_indexes = input.required_sql_indexes,
                .privacy_policy_version = input.privacy_policy_version,
                .relational_query = input.query orelse return error.InvalidRetainedReadQuery,
                .filter_query_json = input.filter_query_json,
                .inclusive_from = input.inclusive_from,
                .exclusive_to = input.exclusive_to,
                .sql_document_preimage = input.sql_document_preimage,
                .include_content_hashes = input.include_content_hashes,
                .include_range_proofs = input.include_range_proofs,
                .row_policy_principal_proof = input.row_policy_principal_proof,
                .row_policy_database = input.row_policy_database,
            }, deadline);
            errdefer owner.registry.close(opened.token, scope) catch {};
            if (opened.required_indexes_digest) |digest| return encode(alloc, .{ .token = opened.token, .text_filter_digest = opened.text_filter_digest, .required_indexes_digest = digest });
            if (opened.text_filter_digest) |digest| return encode(alloc, .{ .token = opened.token, .text_filter_digest = digest });
            return encode(alloc, .{ .token = opened.token });
        },
        .open_frozen => {
            if (input.token != null or input.sql_document_preimage) return error.InvalidRetainedReadQuery;
            const token = try owner.openFrozen(scope, input.connection, table, input.frozen.?, input.from, input.to, .{
                .relational_query = input.query orelse return error.InvalidRetainedReadQuery,
                .filter_query_json = input.filter_query_json,
                .inclusive_from = input.inclusive_from,
                .exclusive_to = input.exclusive_to,
                .include_content_hashes = input.include_content_hashes,
                .include_range_proofs = input.include_range_proofs,
                .privacy_policy_version = input.privacy_policy_version,
                .row_policy_principal_proof = input.row_policy_principal_proof,
                .row_policy_database = input.row_policy_database,
            }, deadline);
            errdefer owner.registry.close(token, scope) catch {};
            return encode(alloc, .{ .token = token });
        },
        .open_snapshot => {
            const token = try owner.openSnapshot(scope, input.token orelse return error.InvalidRetainedReadToken, input.connection, input.from, input.to, .{
                .privacy_policy_version = input.privacy_policy_version,
                .relational_query = input.query orelse return error.InvalidRetainedReadQuery,
                .filter_query_json = input.filter_query_json,
                .inclusive_from = input.inclusive_from,
                .exclusive_to = input.exclusive_to,
                .sql_document_preimage = input.sql_document_preimage,
                .include_content_hashes = input.include_content_hashes,
                .include_range_proofs = input.include_range_proofs,
                .row_policy_principal_proof = input.row_policy_principal_proof,
                .row_policy_database = input.row_policy_database,
            }, deadline);
            errdefer owner.registry.close(token, scope) catch {};
            return encode(alloc, .{ .token = token });
        },
        .graph_open => {
            if (!std.mem.eql(u8, input.graph_table, table)) return error.Forbidden;
            const token = try owner.openGraph(scope, input.token orelse return error.InvalidRetainedReadToken, input.connection, table, input.from, input.to, .{
                .relational_query = input.query orelse return error.InvalidRetainedReadQuery,
                .filter_query_json = input.filter_query_json,
                .inclusive_from = input.inclusive_from,
                .exclusive_to = input.exclusive_to,
                .sql_document_preimage = input.sql_document_preimage,
                .include_content_hashes = input.include_content_hashes,
                .include_range_proofs = input.include_range_proofs,
                .row_policy_principal_proof = input.row_policy_principal_proof,
                .row_policy_database = input.row_policy_database,
            }, deadline);
            errdefer owner.registry.close(token, scope) catch {};
            return encode(alloc, .{ .token = token });
        },
        .next => {
            const token = input.token orelse return error.InvalidRetainedReadToken;
            var page = try owner.next(alloc, scope, token, input.sequence, input.limit);
            defer page.deinit();
            // Cursor has advanced. Encoding failure poisons it instead of
            // allowing a retry to omit a page without an explicit failure.
            errdefer owner.registry.close(token, scope) catch {};
            return native_page.encode(alloc, input.sequence, page.rows, page.after);
        },
        .range_proofs => {
            const proofs = try owner.rangeProofs(alloc, scope, input.token orelse return error.InvalidRetainedReadToken);
            defer alloc.free(proofs);
            return encode(alloc, .{ .range_proofs = proofs });
        },
        .normalize => {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const writes = try owner.normalize(arena.allocator(), scope, input.token orelse return error.InvalidRetainedReadToken, input.writes);
            return encode(alloc, .{ .writes = writes });
        },
        .close => {
            try owner.registry.close(input.token orelse return error.InvalidRetainedReadToken, scope);
            return encode(alloc, .{});
        },
    }
}

pub fn encode(alloc: std.mem.Allocator, response: Response) ![]u8 {
    // Bound actual writer growth, including JSON string escaping, before it
    // allocates. Returned bytes have no allocator callbacks and may be freed
    // directly through the backing allocator after this budget goes away.
    var budget: @import("antfly_local_sources").sql_memory_budget = .{ .backing = alloc, .limit = max_response_bytes };
    const bytes = std.json.Stringify.valueAlloc(budget.allocator(), response, .{}) catch |err| {
        if (budget.exhausted) return error.RetainedReadPageTooLarge;
        return err;
    };
    errdefer alloc.free(bytes);
    if (bytes.len > max_response_bytes) return error.RetainedReadPageTooLarge;
    return bytes;
}

pub const decodePage = native_page.decode;

pub const consumer_tests = consumerTests();
comptime {
    if (@import("builtin").is_test) _ = consumer_tests;
}
fn consumerTests() type {
    if (!@import("builtin").is_test) return struct {};
    const root = @import("antfly_source_root");
    if (@hasDecl(root, "implementation_tests_only") and root.implementation_tests_only) return struct {};
    return struct {
        test "retained read RPC native pages preserve typed payloads" {
            const Probe = struct {
                fn run(a: std.mem.Allocator) !void {
                    const src = @import("antfly_local_sources");
                    var arena = std.heap.ArenaAllocator.init(a);
                    defer arena.deinit();
                    const owned = arena.allocator();
                    var array = try src.sql_array_text.decode(a, .int64, "[0:2]={9007199254740993,NULL,-7}", .{});
                    defer array.deinit();
                    var context: src.sql_numeric_value.Context = .{ .alloc = a };
                    var number = try src.sql_numeric_value.parse(&context, "9007199254740993.1200");
                    defer number.deinit();
                    const layout = try src.sql_catalog.Row.TypedLayout.init(owned, &.{ "a", "n", "j", "z", "missing", "f", "_id" });
                    const values = [_]src.sql_catalog.Row.Cell{ .typedArray(&array.value), .typedNumeric(&number.value), .json(.null), .{}, .{}, .json(.{ .float = std.math.nan(f64) }), .json(.{ .string = "payload-id" }) };
                    const rows = [_]reads.RelationalReadView.Row{.{ .id = "row", .version = std.math.maxInt(u64), .schema_version = 3, .value = .null, .typed_cells = .{ .layout = layout, .values = &values, .presence = &.{ true, true, true, true, false, true, true } }, .expected_content_digest = @splat(7) }};
                    const bytes = try native_page.encode(a, 4, &rows, "next");
                    defer a.free(bytes);
                    var page = try decodePage(a, bytes, 4, 3, 1);
                    defer page.deinit();
                    const row: src.sql_catalog.Row = .{ .id = page.rows[0].id, .version = page.rows[0].version, .value = page.rows[0].value, .typed_cells = page.rows[0].typed_cells };
                    try std.testing.expectEqual(@as(u64, std.math.maxInt(u64)), row.version);
                    try std.testing.expectEqual(@as([32]u8, @splat(7)), page.rows[0].expected_content_digest.?);
                    try std.testing.expectEqual(@as(i64, 9007199254740993), (try row.cell("a")).array.?.flatCell(0).value.integer);
                    try std.testing.expectEqual(@as(i32, 0), (try row.cell("a")).array.?.dimensions[0].lower);
                    try std.testing.expect((try row.cell("a")).array.?.flatCell(1).sql_null);
                    try std.testing.expect((try row.cell("a")).array.?.stored != null);
                    const text = try src.sql_numeric_value.format(&context, (try row.cell("n")).numeric.?.*);
                    defer a.free(text);
                    try std.testing.expectEqualStrings("9007199254740993.1200", text);
                    try std.testing.expect(!(try row.cell("j")).sql_null);
                    try std.testing.expect((try row.cell("z")).sql_null);
                    try std.testing.expect(!try row.hasField("missing"));
                    try std.testing.expect(std.math.isNan((try row.cell("f")).value.float));
                    try std.testing.expectEqualStrings("row", (try page.rows[0].typed_cells.?.at(6)).value.string);
                    try std.testing.expectEqualStrings("next", page.after.?);
                    @memset(bytes, 0);
                    try std.testing.expectEqualStrings("row", row.id);
                    try std.testing.expectEqual(@as(i64, -7), (try row.cell("a")).array.?.flatCell(2).value.integer);
                }
            };
            try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Probe.run, .{});
        }

        test "retained read RPC native pages reject truncation identity and invalid framing" {
            const a = std.testing.allocator;
            const row: reads.RelationalReadView.Row = .{ .id = "a", .version = 2, .schema_version = 3, .value = .{ .object = .empty }, .sql_nulls = &.{} };
            {
                const bytes = try native_page.encode(a, 4, &.{row}, null);
                defer a.free(bytes);
                for (0..bytes.len) |length| {
                    if (native_page.decode(a, bytes[0..length], 4, 3, 1)) |value| {
                        var page = value;
                        page.deinit();
                        return error.AcceptedTruncatedNativePage;
                    } else |_| {}
                }
                try std.testing.expectError(error.InvalidRetainedReadPage, native_page.decode(a, bytes, 5, 3, 1));
                try std.testing.expectError(error.InvalidRetainedReadPage, native_page.decode(a, bytes, 4, 2, 1));
                try std.testing.expectError(error.InvalidRetainedReadPage, native_page.decode(a, bytes, 4, 3, 0));
            }
        }

        test "retained read RPC native pages tile both axes without losing presence" {
            const src = @import("antfly_local_sources");
            const a = std.testing.allocator;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const owned = arena.allocator();
            const names = try owned.alloc([]const u8, 1025);
            for (names, 0..) |*name, index| name.* = try std.fmt.allocPrint(owned, "c{d}", .{index});
            const layout = try src.sql_catalog.Row.TypedLayout.init(owned, names);
            const cells = try owned.alloc(src.sql_catalog.Row.Cell, names.len);
            for (cells, 0..) |*cell, index| cell.* = .json(.{ .integer = @intCast(index) });
            const rows = try owned.alloc(reads.RelationalReadView.Row, 257);
            for (rows, 0..) |*row, index| row.* = .{ .id = try std.fmt.allocPrint(owned, "r{d}", .{index}), .version = index, .schema_version = 3, .value = .null, .typed_cells = .{ .layout = layout, .values = cells } };
            {
                const bytes = try native_page.encode(a, 4, rows, "next");
                defer a.free(bytes);
                var page = try decodePage(a, bytes, 4, 3, 257);
                defer page.deinit();
                try std.testing.expectEqual(@as(usize, 257), page.rows.len);
                try std.testing.expectEqualStrings("r256", page.rows[256].id);
                try std.testing.expect(page.rows[256].typed_cells.?.columnar != null);
                try std.testing.expectEqual(@as(usize, 0), page.rows[256].typed_cells.?.values.len);
                const value = try page.rows[256].typed_cells.?.at(1024);
                try std.testing.expectEqual(@as(i64, 1024), value.value.integer);
                try std.testing.expect(!value.sql_null);
                try std.testing.expectEqualStrings("next", page.after.?);
                const block = std.mem.indexOf(u8, bytes, "NCB\x02") orelse return error.MissingColumnarBlock;
                bytes[block + 3] = 1;
                try std.testing.expectError(error.InvalidRetainedReadPage, decodePage(a, bytes, 4, 3, 257));
            }
        }

        test "retained read RPC reads and reproduces the released v0.3.8 worker page" {
            const a = std.testing.allocator;
            const released = @embedFile("testdata/v038_retained_page.bin");
            var page = try decodePage(a, released, 0, 0, 1);
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 1), page.rows.len);
            try std.testing.expectEqualStrings("a", page.rows[0].id);
            try std.testing.expectEqualStrings("sensor", (try page.rows[0].cell("device_id")).value.string);
            const encoded = try native_page.encode(a, 0, page.rows, page.after);
            defer a.free(encoded);
            try std.testing.expectEqualSlices(u8, released, encoded);
        }

        test "retained read RPC rejects superseded JSON and ARP1 pages" {
            const a = std.testing.allocator;
            try std.testing.expectError(error.InvalidRetainedReadPage, decodePage(a, "{\"sequence\":4,\"rows\":[],\"after\":null}", 4, 3, 1));
            const page = try native_page.encode(a, 4, &.{}, null);
            defer a.free(page);
            page[3] = 1;
            try std.testing.expectError(error.InvalidRetainedReadPage, decodePage(a, page, 4, 3, 1));
        }
    };
}

test "retained graph request keeps ordinary wire unchanged and explicitly selects graph snapshots" {
    const a = std.testing.allocator;
    const request: Request = .{ .operation = .snapshot, .schema_version = 1 };
    const ordinary = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "graph_indexes") == null);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "\"graph\"") == null);
    var selected = request;
    selected.graph_indexes = &.{"g"};
    const bytes = try std.json.Stringify.valueAlloc(a, selected, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Request, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqualStrings("g", decoded.value.graph_indexes[0]);
    const ordinary_response = try encode(a, .{});
    defer a.free(ordinary_response);
    try std.testing.expect(std.mem.indexOf(u8, ordinary_response, "graph_page") == null);
    try std.testing.expect(std.mem.indexOf(u8, ordinary_response, "text_filter_digest") == null);
    const graph_response = try encode(a, .{ .graph_page = .{
        .proof = .{ .source_sequence = 1, .source_graph_sequence = 1, .applied_sequence = 1, .config_hash = 1, .graph_generation = 1, .reverse_generation = 1, .owner_generation = 1, .ownership_fingerprint = 1, .ttl_read_at_ns = 1 },
        .page = .{ .edges = &.{} },
    } });
    defer a.free(graph_response);
    var graph_decoded = try std.json.parseFromSlice(Response, a, graph_response, .{});
    defer graph_decoded.deinit();
    try std.testing.expectEqual(@as(u64, 1), graph_decoded.value.graph_page.?.proof.source_sequence);
}

test "retained read index requirements preserve legacy wire and attest an exact incarnation" {
    const a = std.testing.allocator;
    var request: Request = .{ .operation = .open, .schema_version = 1 };
    const legacy = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(legacy);
    try std.testing.expect(std.mem.indexOf(u8, legacy, "required_sql_indexes") == null);
    request.required_sql_indexes = &.{.{ .name = "support_fts", .incarnation = 3, .config_hash = 7 }};
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    var parsed = try std.json.parseFromSlice(Request, a, bytes, .{});
    defer parsed.deinit();
    const requirements = types.sql_view_index_requirements;
    const digest = try requirements.digest(parsed.value.required_sql_indexes);
    const legacy_reply = try encode(a, .{});
    defer a.free(legacy_reply);
    try std.testing.expect(std.mem.indexOf(u8, legacy_reply, "required_indexes_digest") == null);
    const reply = try encode(a, .{ .required_indexes_digest = digest });
    defer a.free(reply);
    var decoded = try std.json.parseFromSlice(Response, a, reply, .{});
    defer decoded.deinit();
    try requirements.requireDigest(request.required_sql_indexes, decoded.value.required_indexes_digest);
    var replaced = request.required_sql_indexes[0];
    replaced.incarnation += 1;
    try std.testing.expectError(error.UnsupportedSqlExecution, requirements.requireDigest(&.{replaced}, decoded.value.required_indexes_digest));
}
