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

//! Coordinator reads borrow authority only within the admitted table.
//! Foreign targets use independent grants and publication audiences.
//! Recheck them before releasing any result from a graph attempt.

const std = @import("std");
const types = @import("antfly_local_sources").storage_db_types;
const Request = types.SearchRequest;

pub const checkCoordinator = response.checkCoordinator;
pub const coordinatorFailure = response.coordinatorFailure;
pub const permissionFailure = response.permissionFailure;
pub const ownerRequest = response.ownerRequest;

/// Keep the grant last in the exact outer conjunction recognized by
/// stripInjectedPolicyAlloc. An ordinary retained owner verifies the grant
/// is already present before consuming the complete filter on its own.
pub fn filterWithRowGrantAlloc(alloc: std.mem.Allocator, filter_json: []const u8, row_filter_json: []const u8) ![]u8 {
    if (filter_json.len == 0) return alloc.dupe(u8, row_filter_json);
    return std.fmt.allocPrint(alloc, "{{\"conjuncts\":[{s},{s}]}}", .{ filter_json, row_filter_json });
}

pub const Membership = enum {
    /// Candidate membership and final hydration use the admitted retrieval
    /// predicate, which already includes row authorization.
    retrieval,
    /// Identity scans and already-selected IDs must still satisfy row policy.
    /// Retrieval filters may belong to another relation or contain the very
    /// predicate being resolved (for example a reachable leaf).
    authorized_rows,
};

const RequestField = std.meta.FieldEnum(Request);
const Source = enum { inherit, operation, selector, retrieval, predicate, reset };

/// Every new request field must choose its source before a derived read can
/// compile. In particular, cached decisions, physical plans and hydration
/// authority never cross from a prior execution into a fresh operation.
fn fieldSource(comptime field: RequestField) Source {
    return switch (field) {
        .authorization_filter_query_json,
        .graph_table_read_authorizer,
        .derived_release,
        .recorded_context_audience,
        .privacy_policy_version,
        .index_alias_fences,
        .prepared_read_table_id,
        .identity_read_generation,
        .remote_snapshot,
        .native_query_cut,
        .read_mode,
        .prefer_published_statement,
        .minimum_revision,
        .minimum_revision_token,
        .minimum_revision_domain,
        .minimum_statement,
        .minimum_shard_revisions,
        .telemetry_statement_id,
        .lake_read,
        .graph_owning_table,
        .graph_ttl_now_ns,
        .execution_deadline_ns,
        .cancellation,
        => .inherit,
        .query,
        .index_name,
        .primary_text_index_name,
        .dense,
        .dense_queries,
        .graph_queries,
        .graph_execution_limits,
        .graph_metric_rerank,
        .return_mode,
        .aggregations_json,
        .fields,
        .include_all_fields,
        .include_stored,
        .order_by,
        .search_after,
        .limit,
        .offset,
        => .operation,
        .filter_prefix,
        .filter_doc_ids,
        .filter_doc_ids_positive,
        => .selector,
        .doc_filter_bindings,
        .parsed_filters,
        .exclusion_query_json,
        .exclude_doc_ids,
        => .retrieval,
        .filter_query_json,
        .parsed_filter,
        .parsed_exclusion,
        => .predicate,
        .inference_binding,
        .graph_work_budget,
        .value_search_execution,
        .value_search_candidate_keys,
        .value_search_work,
        .primary_value_scan,
        .value_search_scope,
        .native_text_tie_rank,
        .text_navigation_plan,
        .text_pattern_programs,
        .text_pattern_membership,
        .document_authority_mode,
        .document_authority_group,
        .document_output_allocator,
        .document_output_exact,
        .preserve_json_numbers,
        .document_projection_plan,
        .field_projection_json,
        .field_projection_plan,
        .field_projection_transport,
        .evaluation_json,
        .evaluation_limit,
        .evaluation_matches,
        .evaluation_graph,
        .document_lookup_groups,
        .response_table_name,
        .response_live_read,
        .omit_resolved_indexes,
        .graph_index_complete_snapshot,
        .minimum_competitive_score,
        .competitive_sort_boundary,
        .doc_value_aggregations_json,
        .aggregation_doc_value_scan,
        .count_only,
        .profile,
        .full_text,
        .filter_text,
        .exclusion_text,
        .full_text_queries,
        .sparse,
        .sparse_queries,
        .graph_retrievers,
        .graph_retrievers_json,
        .list_filters,
        .graph_metric_queries,
        .graph_physical_scan_observation,
        .graph_query_transport,
        .merge_config,
        .reranker,
        .reranker_query_text,
        .rerank_order,
        .fusion_union,
        .relation_aggregations_json,
        .relation_aggregation_sources,
        .captured_relations,
        .pruner,
        .max_chunks_per_parent,
        .hierarchy_include_source,
        .hierarchy_include_unit,
        .hierarchy_unit_keys,
        .hierarchy_omit_implicit_source_ancestor_document,
        .hierarchy_match_fields,
        .hierarchy_match_include_all_fields,
        .hierarchy_grouped_matches,
        .hierarchy_group_level,
        .hierarchy_children,
        .hierarchy_parent_admitted,
        .hierarchy_lease_continuation,
        .defer_hierarchy_child_hydration,
        .hierarchy_source_fields,
        .hierarchy_source_include_all_fields,
        .hierarchy_unit_fields,
        .hierarchy_unit_include_all_fields,
        .highlight,
        .search_before,
        .defer_stored_projection,
        .search_effort,
        .distance_over,
        .distance_under,
        .filter_ids,
        .exclude_ids,
        .resolved_doc_filter,
        .resolved_text_doc_filter,
        .native_key_predicate,
        .resolved_doc_filter_owned,
        .resolved_doc_filter_wire_context,
        .graph_query_diagnostic_sink,
        .public_query_started_ns,
        .telemetry_preparation,
        .public_query_clock,
        .require_algebraic_filter_resolution,
        .distributed_text_stats,
        => .reset,
    };
}

/// Project only the operator inputs from SearchRequest, preserving the engine
/// types and defaults. An operator cannot supply a grant or a resolved filter.
pub const Operation = blk: {
    @setEvalBranchQuota(20000);
    const info = @typeInfo(Request).@"struct";
    var names: [info.field_names.len]@TypeOf(info.field_names[0]) = undefined;
    var field_types: [info.field_names.len]type = undefined;
    var attrs: [info.field_names.len]@TypeOf(info.field_attrs[0]) = undefined;
    var count: usize = 0;
    for (info.field_names, 0..) |name, i| {
        switch (fieldSource(@field(RequestField, name))) {
            .operation, .selector => {
                names[count] = name;
                field_types[count] = info.field_types[i];
                attrs[count] = info.field_attrs[i];
                count += 1;
            },
            .inherit, .retrieval, .predicate, .reset => {},
        }
    }
    break :blk @Struct(.auto, null, names[0..count], field_types[0..count], attrs[0..count]);
};

pub fn derive(parent: Request, comptime scope: Membership, operation: Operation) Request {
    @setEvalBranchQuota(20000);
    var child: Request = .{};
    inline for (@typeInfo(Request).@"struct".field_names) |name| {
        switch (comptime fieldSource(@field(RequestField, name))) {
            .inherit => @field(child, name) = @field(parent, name),
            .operation => @field(child, name) = @field(operation, name),
            .selector => @field(child, name) = if (scope == .retrieval) @field(parent, name) else @field(operation, name),
            .retrieval => if (scope == .retrieval) {
                @field(child, name) = @field(parent, name);
            },
            .predicate, .reset => {},
        }
    }
    child.filter_query_json = parent.authorization_filter_query_json;
    if (scope == .retrieval) {
        if (parent.filter_query_json.len != 0) {
            child.filter_query_json = parent.filter_query_json;
            if (parent.parsed_filter) |parsed| {
                if (parsed.matches(child.filter_query_json)) child.parsed_filter = parsed;
            }
        }
        if (parent.parsed_exclusion) |parsed| {
            if (parsed.matches(child.exclusion_query_json)) child.parsed_exclusion = parsed;
        }
    }
    return child;
}

test "artifact graph expansion operators cannot supply their own authorization or execution state" {
    inline for (.{ "authorization_filter_query_json", "graph_table_read_authorizer", "derived_release", "recorded_context_audience", "privacy_policy_version", "remote_snapshot", "parsed_filter", "parsed_exclusion", "cancellation", "execution_deadline_ns" }) |field| {
        try std.testing.expect(@hasField(Request, field));
        try std.testing.expect(!@hasField(Operation, field));
    }
}

test "artifact graph expansion inherits statement visibility and trace identity" {
    const parent = Request{
        .read_mode = .at_least,
        .minimum_revision_token = "revision",
        .minimum_statement = .{ .table_id = 7, .lineage = @splat(3), .instant = 42 },
        .telemetry_statement_id = 71,
        .telemetry_preparation = .{ .preflight_ns = 27 },
    };
    inline for (.{ Membership.authorized_rows, Membership.retrieval }) |scope| {
        const child = derive(parent, scope, .{});
        try std.testing.expectEqual(parent.read_mode, child.read_mode);
        try std.testing.expectEqualStrings(parent.minimum_revision_token.?, child.minimum_revision_token.?);
        try std.testing.expectEqualDeep(parent.minimum_statement, child.minimum_statement);
        try std.testing.expectEqual(parent.telemetry_statement_id, child.telemetry_statement_id);
        try std.testing.expectEqual(0, child.telemetry_preparation.elapsed());
    }
}

test "artifact graph expansion never borrows stale parsed membership for row policy" {
    const predicates = @import("antfly_local_sources").storage_db_query_predicate;
    const stale = try predicates.parseOwned(std.testing.allocator,
        \\{"doc_id":["stale"]}
    );
    defer predicates.destroyOwned(std.testing.allocator, stale);
    const operation = Operation{ .filter_doc_ids = &.{"candidate"}, .filter_doc_ids_positive = true };
    var parent = Request{
        .parsed_filter = stale,
        .parsed_exclusion = stale,
        .filter_doc_ids = &.{"parent"},
        .value_search_candidate_keys = &.{"stale"},
        .primary_value_scan = true,
        .document_authority_group = 17,
        .hierarchy_parent_admitted = true,
        .hierarchy_unit_keys = &.{"previous-unit"},
        .resolved_doc_filter_owned = true,
        .resolved_doc_filter = stale,
        .resolved_text_doc_filter = stale,
        .authorization_filter_query_json =
        \\{"doc_id":["allowed"]}
        ,
    };
    inline for (.{ Membership.authorized_rows, Membership.retrieval }) |scope| {
        const child = derive(parent, scope, operation);
        try std.testing.expectEqualStrings(parent.authorization_filter_query_json, child.filter_query_json);
        try std.testing.expect(child.parsed_filter == null and child.parsed_exclusion == null);
        try std.testing.expectEqualStrings(if (scope == .retrieval) "parent" else "candidate", child.filter_doc_ids[0]);
        try std.testing.expectEqual(scope == .authorized_rows, child.filter_doc_ids_positive);
        try std.testing.expect(!child.resolved_doc_filter_owned and !child.primary_value_scan);
        try std.testing.expect(!child.hierarchy_parent_admitted and child.document_authority_group == 0);
        try std.testing.expect(child.value_search_candidate_keys.len == 0);
        try std.testing.expectEqual(0, child.hierarchy_unit_keys.len);
        try std.testing.expect(child.resolved_doc_filter == null and child.resolved_text_doc_filter == null);
    }
    parent.filter_query_json = parent.authorization_filter_query_json;
    parent.parsed_filter = stale;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_filter == null);
    parent.exclusion_query_json = stale.source;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_exclusion == stale);
    try std.testing.expect(derive(parent, .authorized_rows, .{}).parsed_exclusion == null);
    parent.filter_query_json = stale.source;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_filter == stale);
}

/// Borrow the admitted graph source for the lifetime of one attempt. Nested
/// MATCH predicates reuse its grants and cuts while maintaining independent
/// decision caches. Foreign nodes still obtain their own per-table grant.
pub const GraphSource = struct {
    topology_epoch: u64,
    index_alias_fences: []const types.IndexAliasFence,
    identity_read_generation: ?u64,
    identity_read_generations: []const types.ShardIdentityReadGeneration,
    filter_query_json: []const u8,
    exclusion_query_json: []const u8,
    resolved_doc_filter: ?*const anyopaque,
    resolved_doc_filter_wire_context: ?types.ResolvedDocFilterWireContext,
    table_authorizer: ?types.GraphTableReadAuthorizer,
    deferred_match_fields: ?[]const []const u8 = null,

    pub fn admitted(req: Request, epoch: u64, generation: ?u64, generations: []const types.ShardIdentityReadGeneration) GraphSource {
        return .{
            .topology_epoch = epoch,
            .index_alias_fences = req.index_alias_fences,
            .identity_read_generation = req.identity_read_generation orelse generation,
            .identity_read_generations = generations,
            .filter_query_json = if (req.filter_query_json.len > 0) req.filter_query_json else req.authorization_filter_query_json,
            .exclusion_query_json = req.exclusion_query_json,
            .resolved_doc_filter = req.resolved_doc_filter,
            .resolved_doc_filter_wire_context = req.resolved_doc_filter_wire_context,
            .table_authorizer = req.graph_table_read_authorizer,
        };
    }
};

/// Synchronous coordinator adapter. The original callback may run in a
/// different compilation unit, so always invoke it via its own dispatcher.
/// Keep only successful grants. Denied nodes never supply result data.
pub const ForeignReads = struct {
    arena: std.heap.ArenaAllocator,
    original: ?types.GraphTableReadAuthorizer,
    tables: std.StringArrayHashMapUnmanaged(Table) = .empty,
    admitted_owners: std.StringHashMapUnmanaged(void) = .empty,
    projections: std.HashMapUnmanaged(Projection, types.RecordedContextAudience, Projection.Context, 80) = .empty,

    const Table = struct {
        physical: []const u8,
        requires_document: bool,
        filter: ?[]const u8,

        fn check(self: Table, logical: []const u8, current: types.GraphTableReadAuthorization) !void {
            if (!current.allowed or self.requires_document != current.requires_document_admission) return error.Forbidden;
            if (!std.mem.eql(u8, self.physical, current.physical_table_name orelse logical)) return error.CatalogGenerationChanged;
            if ((self.filter == null) != (current.filter_query_json == null)) return error.Forbidden;
            if (self.filter) |filter| if (!std.mem.eql(u8, filter, current.filter_query_json.?)) return error.Forbidden;
        }
    };

    const Projection = struct {
        physical: []const u8,
        fields: []const []const u8,

        const Context = struct {
            pub fn hash(_: Context, key: Projection) u64 {
                var h = std.hash.Wyhash.init(0);
                append(&h, key.physical);
                for (key.fields) |field| append(&h, field);
                return h.final();
            }

            fn append(h: *std.hash.Wyhash, bytes: []const u8) void {
                h.update(std.mem.asBytes(&bytes.len));
                h.update(bytes);
            }

            pub fn eql(_: Context, left: Projection, right: Projection) bool {
                return std.mem.eql(u8, left.physical, right.physical) and same(left.fields, right.fields);
            }
        };
    };

    pub fn init(alloc: std.mem.Allocator, original: ?types.GraphTableReadAuthorizer) ForeignReads {
        return .{ .arena = .init(alloc), .original = original };
    }

    pub fn deinit(self: *ForeignReads) void {
        self.arena.deinit();
    }

    pub fn authorizer(self: *ForeignReads) ?types.GraphTableReadAuthorizer {
        const original = self.original orelse return null;
        return .{
            .ctx = self,
            .authorize_table = authorize,
            .authorize_projection = if (original.authorize_projection != null) project else null,
            .response_names = original.response_names,
        };
    }

    fn authorize(ctx: ?*const anyopaque, alloc: std.mem.Allocator, logical: []const u8) anyerror!types.GraphTableReadAuthorization {
        const self: *ForeignReads = @ptrCast(@alignCast(@constCast(ctx.?)));
        var result = try self.original.?.authorize(alloc, logical);
        errdefer result.deinit(alloc);
        if (self.tables.get(logical)) |prior| {
            try prior.check(logical, result);
        } else if (result.allowed) {
            const a = self.arena.allocator();
            const key = try a.dupe(u8, logical);
            const physical = if (result.physical_table_name) |name| try a.dupe(u8, name) else key;
            try self.admitted_owners.ensureUnusedCapacity(a, 1);
            try self.tables.put(a, key, .{
                .physical = physical,
                .requires_document = result.requires_document_admission,
                .filter = if (result.filter_query_json) |filter| try a.dupe(u8, filter) else null,
            });
            self.admitted_owners.putAssumeCapacity(physical, {});
        }
        return result;
    }

    fn strings(a: std.mem.Allocator, values: []const []const u8) ![]const []const u8 {
        const copy = try a.alloc([]const u8, values.len);
        for (copy, values) |*dest, value| dest.* = try a.dupe(u8, value);
        return copy;
    }

    fn project(ctx: ?*const anyopaque, physical: []const u8, fields: []const []const u8) anyerror!types.RecordedContextAudience {
        const self: *ForeignReads = @ptrCast(@alignCast(@constCast(ctx.?)));
        // A projection callback checks artifact sources. It may assume the
        // target itself has a row grant in this attempt's release checks.
        if (!self.admitted_owners.contains(physical)) return error.Forbidden;
        const audience = try self.original.?.authorizeProjection(physical, fields);
        // An attempt may revisit a projection during hydration or its own
        // release check. Always ask for fresh admission, retaining one immutable
        // snapshot per projection through the outer result handoff.
        const key: Projection = .{ .physical = physical, .fields = fields };
        if (self.projections.get(key)) |prior| {
            try checkAudience(prior, audience);
            return prior;
        }
        const a = self.arena.allocator();
        // Hydration may authorize other owners before dispatch. Hand the
        // worker the same immutable audience we will check at release.
        const snapshot: types.RecordedContextAudience = .{
            .all_artifacts = audience.all_artifacts,
            .artifacts = try strings(a, audience.artifacts),
            .allowed_source_ids = try strings(a, audience.allowed_source_ids),
        };
        try self.projections.put(a, .{
            .physical = try a.dupe(u8, physical),
            .fields = try strings(a, fields),
        }, snapshot);
        return snapshot;
    }

    fn same(lhs: []const []const u8, rhs: []const []const u8) bool {
        if (lhs.len != rhs.len) return false;
        for (lhs, rhs) |left, right| if (!std.mem.eql(u8, left, right)) return false;
        return true;
    }

    fn checkAudience(prior: types.RecordedContextAudience, current: types.RecordedContextAudience) !void {
        if (current.all_artifacts != prior.all_artifacts or
            !same(current.artifacts, prior.artifacts) or
            !same(current.allowed_source_ids, prior.allowed_source_ids)) return error.Forbidden;
    }

    pub fn empty(self: *const ForeignReads) bool {
        return self.tables.count() == 0 and self.projections.count() == 0;
    }

    pub fn revalidate(self: *const ForeignReads, alloc: std.mem.Allocator) !void {
        try self.revalidateWith(alloc, self.original orelse return);
    }

    /// At final delivery a new catalog resolver must look up physical owners
    /// again. The admitted resolver's cache only describes the original cut.
    pub fn revalidateWith(self: *const ForeignReads, alloc: std.mem.Allocator, original: types.GraphTableReadAuthorizer) !void {
        for (self.tables.keys(), self.tables.values()) |logical, prior| {
            var current = try original.authorize(alloc, logical);
            defer current.deinit(alloc);
            try prior.check(logical, current);
        }
        var it = self.projections.iterator();
        while (it.next()) |entry| {
            const key = entry.key_ptr.*;
            try checkAudience(entry.value_ptr.*, try original.authorizeProjection(key.physical, key.fields));
        }
    }
};

test "artifact graph expansion rechecks foreign ownership rows and borrowed audiences before release" {
    const Fixture = struct {
        allowed: bool = true,
        physical: []const u8 = "table:4",
        filter: ?[]const u8 = "tenant-a",
        document: bool = true,
        source: [3]u8 = "t:1".*,
        sources: [1][]const u8 = undefined,
        calls: usize = 0,

        fn grant(ctx: ?*const anyopaque, a: std.mem.Allocator, name: []const u8) !types.GraphTableReadAuthorization {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ctx.?)));
            try std.testing.expectEqualStrings("targets", name);
            self.calls += 1;
            if (!self.allowed) return .{ .allowed = false };
            const physical = try a.dupe(u8, self.physical);
            errdefer a.free(physical);
            return .{
                .allowed = true,
                .requires_document_admission = self.document,
                .physical_table_name = physical,
                .filter_query_json = if (self.filter) |value| try a.dupe(u8, value) else null,
            };
        }

        fn projection(ctx: ?*const anyopaque, name: []const u8, fields: []const []const u8) !types.RecordedContextAudience {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ctx.?)));
            try std.testing.expectEqualStrings("table:4", name);
            try std.testing.expectEqualStrings("brief", fields[0]);
            self.sources[0] = &self.source;
            return .{ .artifacts = &.{"brief"}, .allowed_source_ids = &self.sources };
        }
    };
    const a = std.testing.allocator;
    var fixture = Fixture{};
    var reads = ForeignReads.init(a, .{ .ctx = &fixture, .authorize_table = Fixture.grant, .authorize_projection = Fixture.projection });
    defer reads.deinit();
    const scoped = reads.authorizer().?;
    try std.testing.expectError(error.Forbidden, scoped.authorizeProjection("table:4", &.{"brief"}));
    fixture.allowed = false;
    var denied = try scoped.authorize(a, "targets");
    defer denied.deinit(a);
    try std.testing.expect(!denied.allowed);
    try std.testing.expectError(error.Forbidden, scoped.authorizeProjection("table:4", &.{"brief"}));
    try std.testing.expect(reads.empty());
    fixture.allowed = true;
    for (0..2) |_| {
        var grant = try scoped.authorize(a, "targets");
        defer grant.deinit(a);
        try std.testing.expect(grant.allowed);
    }
    try std.testing.expectError(error.Forbidden, scoped.authorizeProjection("targets", &.{"brief"}));
    try std.testing.expectError(error.Forbidden, scoped.authorizeProjection("table:5", &.{"brief"}));
    var fields = [_][]const u8{"brief"};
    const first = try scoped.authorizeProjection("table:4", &fields);
    const second = try scoped.authorizeProjection("table:4", &.{"brief"});
    try std.testing.expectEqual(1, reads.projections.count());
    fields[0] = "changed";
    try reads.revalidate(a);
    try std.testing.expectEqual(@as(usize, 4), fixture.calls);
    fixture.source[2] = '2';
    try std.testing.expectEqualStrings("t:1", first.allowed_source_ids[0]);
    try std.testing.expectEqualStrings("t:1", second.allowed_source_ids[0]);
    try std.testing.expectError(error.Forbidden, scoped.authorizeProjection("table:4", &.{"brief"}));
    try std.testing.expectError(error.Forbidden, reads.revalidate(a));
    fixture.source[2] = '1';
    fixture.physical = "table:5";
    try std.testing.expectError(error.CatalogGenerationChanged, reads.revalidate(a));
    fixture.physical = "table:4";
    fixture.filter = "tenant-b";
    try std.testing.expectError(error.Forbidden, scoped.authorize(a, "targets"));
    fixture.filter = null;
    try std.testing.expectError(error.Forbidden, reads.revalidate(a));
    fixture.filter = "tenant-a";
    fixture.document = false;
    try std.testing.expectError(error.Forbidden, reads.revalidate(a));
    fixture.document = true;
    fixture.allowed = false;
    try std.testing.expectError(error.Forbidden, reads.revalidate(a));
}

const response = @import("antfly_local_sources").api_query_response;

/// Synchronous handoff for derived results. Producers can switch between
/// owned JSON, wire, typed and graph delivery after planning. Recheck at the
/// selected handoff, without buffering a stream or extending a borrowed view.
pub fn Release(comptime Grant: type) type {
    return struct {
        grant: ?Grant,
        original: ?response.Delivery = null,
        stream: enum { idle, started, consumed, finished, failed } = .idle,
        expected: usize = 0,
        written: usize = 0,

        const Self = @This();

        pub fn checkpoint(self: *Self) ?Request.DerivedRelease {
            if (self.grant == null) return null;
            return Request.DerivedRelease.init(self, beforeHandoff);
        }

        fn beforeHandoff(ptr: *anyopaque) !void {
            const self: *Self = @ptrCast(@alignCast(ptr));
            if (self.stream != .idle) return error.Forbidden;
            errdefer self.stream = .failed;
            try self.grant.?.revalidate();
        }

        pub fn wrap(self: *Self, requested: ?response.Delivery) ?response.Delivery {
            if (self.grant == null) return requested;
            const original = requested orelse return null;
            self.original = original;
            // New delivery channels must declare how authority travels with
            // them. Only producer-side preparation and limits pass through.
            var sink: response.Delivery = undefined;
            const Field = std.meta.FieldEnum(response.Delivery);
            inline for (comptime std.meta.tags(Field).*) |field| {
                @field(sink, @tagName(field)) = switch (field) {
                    .ptr => self,
                    .boundary_dispatch => response.Delivery.local_dispatch,
                    .start_fn => start,
                    .write_fn => write,
                    .typed_result => if (original.typed_result != null) .{ .ptr = self, .consume = typed } else null,
                    .native_graph_result => if (original.native_graph_result != null) .{ .ptr = self, .consume = graph } else null,
                    .authorization, .prefer_retained_snapshot, .max_bytes, .preparation_bytes, .spill_io, .consume_columns, .hydrator => @field(original, @tagName(field)),
                };
            }
            return sink;
        }

        fn start(ctx: *anyopaque, size: usize) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            if (self.stream != .idle) return error.Forbidden;
            errdefer self.stream = .failed;
            try self.grant.?.revalidate();
            const sink = self.original.?;
            try sink.start(size);
            self.expected = size;
            self.stream = .started;
        }

        fn write(ctx: *anyopaque, bytes: []const u8) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            if (self.stream != .started) return error.Forbidden;
            // start may block on the transport. Recheck after it and after
            // every subsequent pause before releasing more result bytes.
            errdefer self.stream = .failed;
            if (bytes.len > self.expected - self.written) return error.QueryDeliveryFailed;
            if (bytes.len != 0) try self.grant.?.revalidate();
            const sink = self.original.?;
            try sink.write(bytes);
            self.written += bytes.len;
        }

        // A borrowed result is one synchronous handoff. A denied grant or
        // failed consumer must not fall back to another sink on this admission.
        fn consume(self: *Self, comptime field: []const u8, value: anytype) !void {
            if (self.stream != .idle) return error.Forbidden;
            self.stream = .failed;
            try self.grant.?.revalidate();
            const sink = @field(self.original.?, field).?;
            try sink.deliver(value);
            self.stream = .consumed;
        }

        fn typed(ctx: *anyopaque, view: response.ResultView) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            try self.consume("typed_result", view);
        }

        fn graph(ctx: *anyopaque, results: []const types.GraphSearchResult) anyerror!void {
            const self: *Self = @ptrCast(@alignCast(ctx));
            try self.consume("native_graph_result", results);
        }

        pub fn finish(self: *Self, alloc: std.mem.Allocator, value: response.QueryResponse) !response.QueryResponse {
            var result = value;
            errdefer result.deinit(alloc);
            const grant = self.grant orelse return result;
            // Final delivery spends this admission even when verification
            // fails. A retry after revocation must start with fresh reads.
            const state = self.stream;
            self.stream = .failed;
            switch (state) {
                .failed, .finished => return error.Forbidden,
                .idle => {
                    if (result.delivered_bytes != null) return error.QueryDeliveryFailed;
                    try grant.revalidate();
                },
                .started, .consumed => {
                    if (result.json.len != 0 or result.delivered_bytes != self.expected or
                        self.written != self.expected) return error.QueryDeliveryFailed;
                },
            }
            self.stream = .finished;
            return result;
        }
    };
}

test "artifact graph expansion operators recheck each buffered projection with a fresh resolver" {
    const Resolver = struct {
        withdrawn: ?[]const u8 = null,

        fn authorizer(self: *const @This()) types.GraphTableReadAuthorizer {
            return .{ .ctx = self, .authorize_table = table, .authorize_projection = project };
        }

        fn table(_: ?*const anyopaque, a: std.mem.Allocator, logical: []const u8) !types.GraphTableReadAuthorization {
            try std.testing.expectEqualStrings("targets", logical);
            return .{ .allowed = true, .physical_table_name = try a.dupe(u8, "table:4") };
        }

        fn project(ctx: ?*const anyopaque, physical: []const u8, fields: []const []const u8) !types.RecordedContextAudience {
            const self: *const @This() = @ptrCast(@alignCast(ctx.?));
            try std.testing.expectEqualStrings("table:4", physical);
            try std.testing.expectEqual(1, fields.len);
            const narrowed = if (self.withdrawn) |name| std.mem.eql(u8, name, fields[0]) else false;
            return .{
                .artifacts = fields,
                .allowed_source_ids = if (narrowed) &.{"t:1"} else &.{ "t:1", "t:2" },
            };
        }
    };
    const Grant = struct {
        reads: *const ForeignReads,
        current: *const Resolver,

        pub fn revalidate(self: @This()) !void {
            try self.reads.revalidateWith(std.testing.allocator, self.current.authorizer());
        }
    };
    const a = std.testing.allocator;
    const admitted = Resolver{};
    for ([_]?[]const u8{ null, "brief", "topics" }) |withdrawn| {
        var current = Resolver{};
        var buffered = ForeignReads.init(a, admitted.authorizer());
        defer buffered.deinit();
        var release = Release(Grant){ .grant = .{ .reads = &buffered, .current = &current } };
        {
            var attempt = ForeignReads.init(a, buffered.authorizer());
            defer attempt.deinit();
            const ranked = derive(.{
                .graph_table_read_authorizer = attempt.authorizer(),
                .derived_release = release.checkpoint(),
            }, .retrieval, .{});
            var access = try ranked.graph_table_read_authorizer.?.authorize(a, "targets");
            defer access.deinit(a);
            var selector: [1][]const u8 = undefined;
            for ([_][]const u8{ "brief", "topics" }) |field| {
                selector[0] = field;
                const child = derive(ranked, .authorized_rows, .{ .fields = &selector, .include_all_fields = false });
                const audience = try child.graph_table_read_authorizer.?.authorizeProjection(access.physical_table_name.?, child.fields);
                try std.testing.expectEqual(2, audience.allowed_source_ids.len);
                try child.derived_release.?.revalidate();
            }
            selector[0] = "reused";
            try attempt.revalidate(a);
        }
        // The original resolver and its borrowed field lists are gone. The
        // physical target still grants the same read on both projections.
        buffered.original = null;
        current.withdrawn = withdrawn;
        const payload =
            \\{"brief":"summary","topics":["topic"]}
        ;
        const json = try a.dupe(u8, payload);
        if (withdrawn != null) {
            try std.testing.expectError(error.Forbidden, release.finish(a, .{ .json = json }));
            current.withdrawn = null;
            try std.testing.expectError(error.Forbidden, release.checkpoint().?.revalidate());
        } else {
            var result = try release.finish(a, .{ .json = json });
            defer result.deinit(a);
            try std.testing.expectEqualStrings(payload, result.json);
        }
    }
}

test "artifact graph expansion checks release before every owned or synchronous result" {
    const Access = struct {
        allowed: *bool,

        pub fn revalidate(self: @This()) !void {
            if (!self.allowed.*) return error.Forbidden;
        }
    };
    const Sink = struct {
        calls: usize = 0,

        fn record(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }

        fn start(raw: *anyopaque, _: usize) !void {
            record(raw);
        }
        fn write(raw: *anyopaque, _: []const u8) !void {
            record(raw);
        }
        fn typed(raw: *anyopaque, _: response.ResultView) !void {
            record(raw);
        }
        fn graph(raw: *anyopaque, _: []const types.GraphSearchResult) !void {
            record(raw);
        }
    };
    const a = std.testing.allocator;
    var allowed = true;
    var gate = Release(Access){ .grant = .{ .allowed = &allowed } };
    var model = Release(Access){ .grant = gate.grant };
    const child = derive(.{ .derived_release = model.checkpoint() }, .retrieval, .{});
    try child.derived_release.?.revalidate();
    allowed = false;
    const callback = child.derived_release.?;
    const denied_status = callback.check(callback.ptr);
    try std.testing.expectEqual(@import("antfly_runtime_abi").error_abi.statusFromError(error.Forbidden), denied_status);
    try std.testing.expectError(error.Forbidden, callback.revalidate());
    allowed = true;
    // A reranker fallback cannot revive the denied admission.
    try std.testing.expectError(error.Forbidden, model.finish(a, .{ .json = &.{} }));
    var wire = Sink{};
    var typed = Sink{};
    var graph = Sink{};
    const sink = gate.wrap(.{
        .ptr = &wire,
        .start_fn = Sink.start,
        .write_fn = Sink.write,
        .typed_result = .{ .ptr = &typed, .consume = Sink.typed },
        .native_graph_result = .{ .ptr = &graph, .consume = Sink.graph },
    }).?;
    const row = sink.typed_result.?;
    const relation = sink.native_graph_result.?;
    const view: response.ResultView = .{ .result = .{ .took = 0, .status = 200 } };
    allowed = false;
    var denied = Release(Access){ .grant = gate.grant };
    const refused = denied.wrap(gate.original).?;
    try std.testing.expectError(error.Forbidden, refused.start_fn(refused.ptr, 2));
    try std.testing.expectError(error.Forbidden, sink.write_fn(sink.ptr, "{}"));
    var owned = Release(Access){ .grant = gate.grant };
    const fallback = owned.wrap(gate.original).?;
    try std.testing.expectError(error.Forbidden, owned.finish(a, .{ .json = try a.dupe(u8, "{}") }));
    allowed = true;
    try std.testing.expectError(error.Forbidden, owned.finish(a, .{ .json = try a.dupe(u8, "{}") }));
    try std.testing.expectError(error.Forbidden, fallback.start_fn(fallback.ptr, 2));
    try std.testing.expectError(error.Forbidden, owned.checkpoint().?.revalidate());
    var malformed = Release(Access){ .grant = gate.grant };
    try std.testing.expectError(error.QueryDeliveryFailed, malformed.finish(a, .{ .json = &.{}, .delivered_bytes = 0 }));
    try std.testing.expectError(error.Forbidden, malformed.finish(a, .{ .json = try a.dupe(u8, "{}") }));
    for ([_]bool{ false, true }) |native| {
        allowed = false;
        var attempt = Release(Access){ .grant = gate.grant };
        const delivery = attempt.wrap(gate.original).?;
        const t = delivery.typed_result.?;
        const g = delivery.native_graph_result.?;
        if (native) {
            try std.testing.expectError(error.Forbidden, g.consume(g.ptr, &.{}));
        } else {
            try std.testing.expectError(error.Forbidden, t.consume(t.ptr, view));
        }
        allowed = true;
        try std.testing.expectError(error.Forbidden, g.consume(g.ptr, &.{}));
        try std.testing.expectError(error.Forbidden, t.consume(t.ptr, view));
        try std.testing.expectError(error.Forbidden, delivery.start_fn(delivery.ptr, 2));
        try std.testing.expectError(error.Forbidden, attempt.finish(a, .{ .json = try a.dupe(u8, "{}") }));
    }
    try std.testing.expectEqual(0, wire.calls + typed.calls + graph.calls);
    for ([_]bool{ false, true }) |native| {
        var attempt = Release(Access){ .grant = gate.grant };
        const delivery = attempt.wrap(gate.original).?;
        const t = delivery.typed_result.?;
        const g = delivery.native_graph_result.?;
        if (native) try g.consume(g.ptr, &.{}) else try t.consume(t.ptr, view);
        try std.testing.expectError(error.Forbidden, g.consume(g.ptr, &.{}));
        try std.testing.expectError(error.Forbidden, t.consume(t.ptr, view));
        var mixed = attempt;
        try std.testing.expectError(error.QueryDeliveryFailed, mixed.finish(a, .{ .json = try a.dupe(u8, "{}"), .delivered_bytes = 0 }));
        try std.testing.expectError(error.Forbidden, mixed.finish(a, .{ .json = &.{}, .delivered_bytes = 0 }));
        _ = try attempt.finish(a, .{ .json = &.{}, .delivered_bytes = 0 });
        try std.testing.expectError(error.Forbidden, attempt.finish(a, .{ .json = &.{}, .delivered_bytes = 0 }));
    }
    try std.testing.expectError(error.Forbidden, refused.start_fn(refused.ptr, 2));
    try sink.start_fn(sink.ptr, 2);
    try sink.write_fn(sink.ptr, "{");
    var truncated = gate;
    try std.testing.expectError(error.QueryDeliveryFailed, truncated.finish(a, .{ .json = &.{}, .delivered_bytes = 2 }));
    try std.testing.expectError(error.Forbidden, truncated.finish(a, .{ .json = &.{}, .delivered_bytes = 2 }));
    allowed = false;
    try std.testing.expectError(error.Forbidden, sink.write_fn(sink.ptr, "}"));
    // A new admission must start a new result, even if access is restored.
    allowed = true;
    try std.testing.expectError(error.Forbidden, sink.start_fn(sink.ptr, 2));
    try std.testing.expectError(error.Forbidden, sink.write_fn(sink.ptr, "}"));
    try std.testing.expectError(error.Forbidden, row.consume(row.ptr, view));
    try std.testing.expectError(error.Forbidden, relation.consume(relation.ptr, &.{}));
    try std.testing.expectError(error.Forbidden, gate.finish(a, .{ .json = try a.dupe(u8, "{}") }));
    try std.testing.expectEqual(2, wire.calls);
    try std.testing.expectEqual(1, typed.calls);
    try std.testing.expectEqual(1, graph.calls);
}

test "artifact graph expansion accepts only completed handoffs and preserves producer limits" {
    const Grant = struct {
        pub fn revalidate(_: @This()) !void {}
    };
    const Sink = struct {
        fn start(_: *anyopaque, _: usize) !void {}
        fn write(_: *anyopaque, _: []const u8) !void {}
        fn reject(_: *anyopaque, _: response.ResultView) !void {
            return error.BrokenPipe;
        }
    };
    const a = std.testing.allocator;
    var sink: Sink = .{};
    const original = response.Delivery{
        .ptr = &sink,
        .start_fn = Sink.start,
        .write_fn = Sink.write,
        .typed_result = .{ .ptr = &sink, .consume = Sink.reject },
        .max_bytes = 1024,
        .preparation_bytes = 128,
        .consume_columns = true,
    };
    var gate = Release(Grant){ .grant = .{} };
    const out = gate.wrap(original).?;
    try std.testing.expect(out.consume_columns and out.native_graph_result == null);
    try std.testing.expectEqual(original.max_bytes, out.max_bytes);
    try std.testing.expectEqual(original.preparation_bytes, out.preparation_bytes);
    try out.start_fn(out.ptr, 2);
    try out.write_fn(out.ptr, "{");
    try out.write_fn(out.ptr, "}");
    _ = try gate.finish(a, .{ .json = &.{}, .delivered_bytes = 2 });
    try std.testing.expectError(error.Forbidden, out.write_fn(out.ptr, ""));
    try std.testing.expectError(error.Forbidden, gate.finish(a, .{ .json = &.{}, .delivered_bytes = 2 }));

    var overflow = Release(Grant){ .grant = .{} };
    const oversized = overflow.wrap(original).?;
    try oversized.start_fn(oversized.ptr, 1);
    try std.testing.expectError(error.QueryDeliveryFailed, oversized.write_fn(oversized.ptr, "{}"));
    try std.testing.expectError(error.Forbidden, oversized.write_fn(oversized.ptr, "{"));

    var rejected = Release(Grant){ .grant = .{} };
    const delivery = rejected.wrap(original).?;
    const target = delivery.typed_result.?;
    try std.testing.expectError(error.BrokenPipe, target.consume(target.ptr, .{ .result = .{ .took = 0, .status = 200 } }));
    try std.testing.expectError(error.Forbidden, delivery.start_fn(delivery.ptr, 2));
    try std.testing.expectError(error.Forbidden, rejected.finish(a, .{ .json = &.{}, .delivered_bytes = 0 }));
}
