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

pub const Membership = enum {
    /// Candidate membership and final hydration use the admitted retrieval
    /// predicate, which already includes row authorization.
    retrieval,
    /// Identity scans and already-selected IDs must still satisfy row policy.
    /// Retrieval filters may belong to another relation or contain the very
    /// predicate being resolved (for example a reachable leaf).
    authorized_rows,
};

const controls = .{
    "authorization_filter_query_json",
    "graph_table_read_authorizer",
    "recorded_context_audience",
    "privacy_policy_version",
    "index_alias_fences",
    "prepared_read_table_id",
    "identity_read_generation",
    "remote_snapshot",
    "native_query_cut",
    "lake_read",
    "graph_owning_table",
    "graph_ttl_now_ns",
    "execution_deadline_ns",
    "cancellation",
};

/// Copy the admission checks, never a previous check's result or an owned
/// filter. A later owner read must recheck the original version and audience.
/// Result projections and physical execution plans belong to the operation.
pub fn derive(parent: Request, comptime scope: Membership, operation: Request) Request {
    var child = operation;
    inline for (controls) |field| @field(child, field) = @field(parent, field);
    // Parsed and resolved membership is valid only for the exact predicate
    // that created it. Never let a reused operation supply an admission result.
    child.parsed_filter = null;
    child.parsed_exclusion = null;
    child.parsed_filters = null;
    child.exclusion_query_json = "";
    child.resolved_doc_filter = null;
    child.resolved_doc_filter_owned = false;
    child.resolved_doc_filter_wire_context = null;
    child.resolved_text_doc_filter = null;
    child.native_key_predicate = null;
    child.value_search_candidate_keys = &.{};
    child.filter_query_json = parent.authorization_filter_query_json;
    if (scope == .retrieval) {
        if (parent.filter_query_json.len != 0) {
            child.filter_query_json = parent.filter_query_json;
            if (parent.parsed_filter) |parsed| {
                if (parsed.matches(child.filter_query_json)) child.parsed_filter = parsed;
            }
        }
        inline for (.{
            "doc_filter_bindings",     "parsed_filters",  "parsed_exclusion",
            "exclusion_query_json",    "filter_prefix",   "filter_doc_ids",
            "filter_doc_ids_positive", "exclude_doc_ids",
        }) |field| @field(child, field) = @field(parent, field);
    }
    return child;
}

test "artifact graph expansion never borrows stale parsed membership for row policy" {
    const predicates = @import("antfly_local_sources").storage_db_query_predicate;
    const stale = try predicates.parseOwned(std.testing.allocator,
        \\{"doc_id":["stale"]}
    );
    defer predicates.destroyOwned(std.testing.allocator, stale);
    const operation = Request{
        .parsed_filter = stale,
        .filter_query_json = stale.source,
        .resolved_doc_filter = stale,
        .resolved_text_doc_filter = stale,
    };
    var parent = Request{ .authorization_filter_query_json =
        \\{"doc_id":["allowed"]}
    };
    inline for (.{ Membership.authorized_rows, Membership.retrieval }) |scope| {
        const child = derive(parent, scope, operation);
        try std.testing.expectEqualStrings(parent.authorization_filter_query_json, child.filter_query_json);
        try std.testing.expect(child.parsed_filter == null);
        try std.testing.expect(child.resolved_doc_filter == null and child.resolved_text_doc_filter == null);
    }
    parent.filter_query_json = parent.authorization_filter_query_json;
    parent.parsed_filter = stale;
    try std.testing.expect(derive(parent, .retrieval, .{}).parsed_filter == null);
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
    projections: std.ArrayList(Projection) = .empty,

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
        audience: types.RecordedContextAudience,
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
            try self.tables.put(a, key, .{
                .physical = if (result.physical_table_name) |name| try a.dupe(u8, name) else key,
                .requires_document = result.requires_document_admission,
                .filter = if (result.filter_query_json) |filter| try a.dupe(u8, filter) else null,
            });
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
        const audience = try self.original.?.authorizeProjection(physical, fields);
        // Both the requested field slice and the callback's borrowed audience
        // can expire as soon as this operation finishes hydration.
        const a = self.arena.allocator();
        try self.projections.append(a, .{
            .physical = try a.dupe(u8, physical),
            .fields = try strings(a, fields),
            .audience = .{
                .all_artifacts = audience.all_artifacts,
                .artifacts = try strings(a, audience.artifacts),
                .allowed_source_ids = try strings(a, audience.allowed_source_ids),
            },
        });
        return audience;
    }

    fn same(lhs: []const []const u8, rhs: []const []const u8) bool {
        if (lhs.len != rhs.len) return false;
        for (lhs, rhs) |left, right| if (!std.mem.eql(u8, left, right)) return false;
        return true;
    }

    pub fn revalidate(self: *const ForeignReads, alloc: std.mem.Allocator) !void {
        const original = self.original orelse return;
        for (self.tables.keys(), self.tables.values()) |logical, prior| {
            var current = try original.authorize(alloc, logical);
            defer current.deinit(alloc);
            try prior.check(logical, current);
        }
        for (self.projections.items) |prior| {
            const current = try original.authorizeProjection(prior.physical, prior.fields);
            if (current.all_artifacts != prior.audience.all_artifacts or
                !same(current.artifacts, prior.audience.artifacts) or
                !same(current.allowed_source_ids, prior.audience.allowed_source_ids)) return error.Forbidden;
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
    for (0..2) |_| {
        var grant = try scoped.authorize(a, "targets");
        defer grant.deinit(a);
        try std.testing.expect(grant.allowed);
    }
    var fields = [_][]const u8{"brief"};
    _ = try scoped.authorizeProjection("table:4", &fields);
    fields[0] = "changed";
    try reads.revalidate(a);
    try std.testing.expectEqual(@as(usize, 3), fixture.calls);
    fixture.source[2] = '2';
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
