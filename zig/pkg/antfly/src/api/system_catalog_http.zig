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

//! System catalog response shapes. Authentication and scoped authorization are
//! performed by the public handler before these operations are invoked.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const domain = @import("antfly_local_sources").system_catalog_domain;
const routes = @import("../system_catalog/routes.zig");
const operation = @import("antfly_local_sources").api_operation;
const metadata_authority = @import("../metadata/authority.zig");
pub const Response = struct {
    status: u16,
    body: []const u8,
    json: bool = true,
    metadata_mutation_outcome: ?metadata_authority.MutationOutcome = null,
    metadata_mutation_not_admitted: bool = false,
    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.body);
        self.* = undefined;
    }
};

pub const Database = struct { database_id: u64, name: []const u8, description: ?[]const u8 = null, settings_json: []const u8 = "{}", tablespace_name: ?[]const u8 = null };
pub const Namespace = struct { namespace_id: u64, database_id: u64, database_name: []const u8, name: []const u8, description: ?[]const u8 = null, tablespace_name: ?[]const u8 = null };
pub const Tablespace = struct { tablespace_id: u64, name: []const u8, location_json: []const u8, placement_policy_json: []const u8 };

pub fn context() operation.RequestContext {
    return .{};
}

pub fn response(alloc: std.mem.Allocator, status: u16, value: anytype) !Response {
    return .{ .status = status, .body = try std.json.Stringify.valueAlloc(alloc, value, .{ .emit_null_optional_fields = false }) };
}

pub fn failure(alloc: std.mem.Allocator, err: anyerror) !Response {
    var result = try response(alloc, domain.httpStatus(err), .{ .@"error" = @errorName(err), .code = @errorName(err) });
    if (err == error.MetadataMutationOutcomeUnknown) result.metadata_mutation_outcome = .unknown;
    return result;
}

pub fn execute(source: anytype, alloc: std.mem.Allocator, request: operation.RequestContext, route: routes.Route, action: ?domain.Action, body: []const u8) !Response {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    if (action) |mutation_action| {
        var mutation: domain.Mutation = .{ .action = mutation_action, .kind = route.kind, .name = route.name orelse return failure(alloc, error.InvalidCatalogName), .database = route.database, .namespace = route.namespace };
        switch (mutation_action) {
            .alter, .comment => return failure(alloc, error.InvalidCatalogMutation),
            .set_definition => {
                if (route.kind != .graph) return failure(alloc, error.InvalidCatalogMutation);
                const Input = struct { expected_revision: []const u8, definition: @import("cypher").catalog.Definition };
                const input = record_reader.parseFromSliceLeaky(Input, a, body, .{}) catch return failure(alloc, error.InvalidCatalogMutation);
                if (input.expected_revision.len == 0 or input.expected_revision[0] < '1' or input.expected_revision[0] > '9') return failure(alloc, error.InvalidCatalogMutation);
                for (input.expected_revision) |digit| if (digit < '0' or digit > '9') return failure(alloc, error.InvalidCatalogMutation);
                mutation.expected_graph_revision = std.fmt.parseInt(u64, input.expected_revision, 10) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.source_json = try std.json.Stringify.valueAlloc(a, input.definition, .{ .emit_null_optional_fields = false });
            },
            .create => if (route.kind == .query_source) {
                const Input = struct { source: std.json.Value };
                const input = record_reader.parseFromSliceLeaky(Input, a, body, .{}) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.source_json = try std.json.Stringify.valueAlloc(a, input.source, .{});
            } else if (route.kind == .graph) {
                _ = @import("cypher").catalog.parseDefinition(a, mutation.name, 1, 1, body) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.source_json = body;
            } else if (route.kind == .tablespace and body.len > 0) {
                const Create = struct { location_json: ?[]const u8 = null, placement_policy_json: ?[]const u8 = null };
                const input = record_reader.parseFromSliceLeaky(Create, a, body, .{}) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.location_json = input.location_json orelse "null";
                mutation.placement_policy = record_reader.parseFromSliceLeaky(domain.PlacementPolicy, a, input.placement_policy_json orelse "{}", .{}) catch return failure(alloc, error.InvalidTablespacePlacementPolicy);
            },
            .rename => {
                const Rename = struct { name: []const u8 };
                const input = record_reader.parseFromSliceLeaky(Rename, a, body, .{}) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.new_name = input.name;
            },
            .set_tablespace => if (body.len > 0) {
                const Binding = struct { tablespace_name: []const u8 };
                const input = record_reader.parseFromSliceLeaky(Binding, a, body, .{}) catch return failure(alloc, error.InvalidCatalogMutation);
                mutation.tablespace = input.tablespace_name;
            },
            .drop => {},
        }
        const result = source.systemCatalog(alloc, request, .{ .mutate = .{ .mutation = mutation } }) catch |err| {
            var rejected = try failure(alloc, err);
            // Operations convert every post-proposal authority loss to an
            // unknown outcome. Only the shared, narrower Raft rejection set
            // proves this mutation never received a log index.
            rejected.metadata_mutation_not_admitted = metadata_authority.isMutationNotAdmittedError(err);
            if (err == error.MetadataMutationNotApplied) rejected.metadata_mutation_outcome = .not_applied;
            return rejected;
        };
        defer alloc.free(result);
        if (mutation_action == .drop or mutation_action == .rename or route.kind == .table) return .{ .status = 204, .body = &.{} };
        return projectMutation(alloc, a, route.kind, mutation_action, result) catch return visibilityPending(alloc);
    }
    const bytes = source.systemCatalog(a, request, .{ .read = .{ .kind = route.kind, .database = route.database, .name = route.name } }) catch |err| return failure(alloc, err);
    return projectSnapshot(alloc, a, route, bytes) catch |err| return failure(alloc, err);
}

fn projectMutation(alloc: std.mem.Allocator, a: std.mem.Allocator, kind: domain.Kind, action: domain.Action, bytes: []const u8) !Response {
    const result = try record_reader.parseFromSliceLeaky(domain.MutationResult, a, bytes, .{});
    const resource = result.resource orelse return error.InvalidCatalogRecord;
    if (resource.kind != kind) return error.InvalidCatalogRecord;
    const status: u16 = if (action == .create) 201 else 200;
    return switch (kind) {
        .database => response(alloc, status, Database{ .database_id = resource.id, .name = resource.name, .description = resource.description, .tablespace_name = result.tablespace_name }),
        .namespace => response(alloc, status, Namespace{ .namespace_id = resource.id, .database_id = resource.parent_id, .database_name = result.database_name orelse return error.InvalidCatalogRecord, .name = resource.name, .description = resource.description, .tablespace_name = result.tablespace_name }),
        .tablespace => response(alloc, status, try tablespaceValue(a, resource)),
        .query_source => response(alloc, status, try sourceValue(a, resource)),
        .graph => response(alloc, status, try graphValue(a, null, resource)),
        .table, .view, .sequence, .routine, .cast, .named_type, .role, .extension, .collation, .publication, .subscription => error.InvalidCatalogMutation,
    };
}

fn visibilityPending(alloc: std.mem.Allocator) !Response {
    return response(alloc, 202, .{ .status = "committed_visibility_pending" });
}

fn projectSnapshot(alloc: std.mem.Allocator, a: std.mem.Allocator, route: routes.Route, bytes: []const u8) !Response {
    var state = record_reader.parseFromSliceLeaky(domain.State, a, bytes, .{ .allocate = .alloc_always }) catch return error.InvalidCatalogRecord;
    var inventory = std.ArrayListUnmanaged(domain.Resource).empty;
    try inventory.appendSlice(a, state.resources);
    if (state.resources.len == 0) {
        try inventory.append(a, domain.default_database);
        try inventory.append(a, domain.default_namespace);
    }
    state.resources = inventory.items;
    var index = try domain.StateIndex.init(a, state);
    defer index.deinit(a);
    const parent_id: u64 = if (route.kind == .namespace) (state.find(.database, 0, route.database) orelse return error.DatabaseNotFound).id else 0;
    const status: u16 = 200;
    if (route.name) |name| {
        const resource = state.find(route.kind, parent_id, name) orelse return error.CatalogNotFound;
        return switch (route.kind) {
            .database => response(alloc, status, databaseValue(&index, resource)),
            .namespace => response(alloc, status, try namespaceValue(&index, resource)),
            .tablespace => response(alloc, status, try tablespaceValue(a, resource)),
            .query_source => response(alloc, status, try sourceValue(a, resource)),
            .graph => response(alloc, status, try graphValue(a, state, resource)),
            .table, .view, .sequence, .routine, .cast, .named_type, .role, .extension, .collation, .publication, .subscription => failure(alloc, error.InvalidCatalogMutation),
        };
    }
    switch (route.kind) {
        .database => {
            var out = std.ArrayListUnmanaged(Database).empty;
            for (state.resources) |r| if (r.kind == .database) try out.append(a, databaseValue(&index, r));
            stable_sort.sort(Database, out.items, {}, struct {
                fn less(_: void, l: Database, r: Database) bool {
                    return std.mem.lessThan(u8, l.name, r.name);
                }
            }.less);
            return response(alloc, status, out.items);
        },
        .namespace => {
            var out = std.ArrayListUnmanaged(Namespace).empty;
            for (state.resources) |r| if (r.kind == .namespace and r.parent_id == parent_id) try out.append(a, try namespaceValue(&index, r));
            stable_sort.sort(Namespace, out.items, {}, struct {
                fn less(_: void, l: Namespace, r: Namespace) bool {
                    return std.mem.lessThan(u8, l.name, r.name);
                }
            }.less);
            return response(alloc, status, out.items);
        },
        .tablespace => {
            var out = std.ArrayListUnmanaged(Tablespace).empty;
            for (state.resources) |r| if (r.kind == .tablespace) try out.append(a, try tablespaceValue(a, r));
            stable_sort.sort(Tablespace, out.items, {}, struct {
                fn less(_: void, l: Tablespace, r: Tablespace) bool {
                    return std.mem.lessThan(u8, l.name, r.name);
                }
            }.less);
            return response(alloc, status, out.items);
        },
        .query_source => {
            var out: std.ArrayList(std.json.Value) = .empty;
            for (state.resources) |r| if (r.kind == .query_source) try out.append(a, try sourceValue(a, r));
            return response(alloc, status, out.items);
        },
        .graph => {
            var out: std.ArrayList(std.json.Value) = .empty;
            for (state.resources) |r| if (r.kind == .graph) try out.append(a, try graphValue(a, state, r));
            return response(alloc, status, out.items);
        },
        .table, .view, .sequence, .routine, .cast, .named_type, .role, .extension, .collation, .publication, .subscription => return failure(alloc, error.InvalidCatalogMutation),
    }
}

fn bindingName(state: *const domain.StateIndex, resource: domain.Resource) ?[]const u8 {
    if (resource.tablespace_id == 0) return null;
    return if (state.byId(.tablespace, resource.tablespace_id)) |r| r.name else null;
}
fn databaseValue(state: *const domain.StateIndex, resource: domain.Resource) Database {
    return .{ .database_id = resource.id, .name = resource.name, .description = resource.description, .tablespace_name = bindingName(state, resource) };
}
fn namespaceValue(state: *const domain.StateIndex, resource: domain.Resource) !Namespace {
    return .{ .namespace_id = resource.id, .database_id = resource.parent_id, .database_name = (state.byId(.database, resource.parent_id) orelse return error.InvalidCatalogRecord).name, .name = resource.name, .description = resource.description, .tablespace_name = bindingName(state, resource) };
}
fn tablespaceValue(alloc: std.mem.Allocator, resource: domain.Resource) !Tablespace {
    return .{ .tablespace_id = resource.id, .name = resource.name, .location_json = resource.location_json, .placement_policy_json = try std.json.Stringify.valueAlloc(alloc, resource.placement_policy, .{ .emit_null_optional_fields = false }) };
}

fn graphValue(a: std.mem.Allocator, state: ?domain.State, resource: domain.Resource) !std.json.Value {
    var definition = try ant_json.parseFromSliceLeaky(ant_json.Value, a, resource.source_json, .{});
    if (state) |current| {
        const graph = try @import("cypher").catalog.parseDefinition(a, resource.name, resource.id, resource.graph_revision, resource.source_json);
        const labels = definition.object.getPtr("labels") orelse return error.InvalidCatalogRecord;
        if (resource.graph_tables.len == graph.labels.len) for (graph.labels, resource.graph_tables, labels.array.items) |fallback, binding, *label| {
            const target = try domain.graphLabelTarget(current, binding, fallback);
            const value: std.json.Value = if (std.mem.eql(u8, target.database, domain.default_database_name) and std.mem.eql(u8, target.namespace, domain.default_namespace_name)) .{ .string = target.table } else try ant_json.parseFromSliceLeaky(ant_json.Value, a, try std.json.Stringify.valueAlloc(a, target, .{}), .{});
            try label.object.put(a, "table", value);
        };
    }
    var object: std.json.ObjectMap = .empty;
    try object.put(a, "graph_id", .{ .string = try std.fmt.allocPrint(a, "{d}", .{resource.id}) });
    try object.put(a, "revision", .{ .string = try std.fmt.allocPrint(a, "{d}", .{resource.graph_revision}) });
    try object.put(a, "name", .{ .string = resource.name });
    try object.put(a, "definition", definition);
    return .{ .object = object };
}

test "system catalog committed mutations retain success when projection fails" {
    const Source = struct {
        snapshot: ?[]const u8,
        fn systemCatalog(self: @This(), alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]const u8 {
            return switch (call) {
                .mutate => try alloc.dupe(u8, "{}"),
                .read => try alloc.dupe(u8, self.snapshot orelse return error.Timeout),
                else => error.UnexpectedCall,
            };
        }
    };
    for ([_]?[]const u8{ null, "invalid JSON", "{}" }) |snapshot| {
        for ([_]domain.Kind{ .database, .query_source }) |kind| {
            const body = if (kind == .query_source) "{\"source\":{\"saved\":\"base\"}}" else "{}";
            var result = try execute(Source{ .snapshot = snapshot }, std.testing.allocator, .{}, .{ .kind = kind, .name = "created" }, .create, body);
            defer result.deinit(std.testing.allocator);
            try std.testing.expectEqual(@as(u16, 202), result.status);
            try std.testing.expectEqualStrings("{\"status\":\"committed_visibility_pending\"}", result.body);
        }
    }
    var result = try execute(Source{ .snapshot = "invalid JSON" }, std.testing.allocator, .{}, .{ .kind = .database, .name = "created" }, null, "");
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 500), result.status);
}

test "system catalog failures use the shared public error envelope" {
    var result = try failure(std.testing.allocator, error.CatalogNotFound);
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 404), result.status);
    const parsed = try std.json.parseFromSlice(struct { @"error": []const u8, code: []const u8 }, std.testing.allocator, result.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("CatalogNotFound", parsed.value.@"error");
    try std.testing.expectEqualStrings("CatalogNotFound", parsed.value.code);
}

test "system catalog mutation response uses admitted identity without a name readback" {
    const Source = struct {
        fn systemCatalog(_: @This(), alloc: std.mem.Allocator, _: operation.RequestContext, call: @import("../system_catalog/server_call.zig").Call) ![]const u8 {
            if (call != .mutate) return error.UnexpectedReadback;
            return std.json.Stringify.valueAlloc(alloc, domain.MutationResult{ .revision = 9, .resource = .{ .kind = .database, .id = 7, .name = "created" } }, .{});
        }
    };
    var result = try execute(Source{}, std.testing.allocator, .{}, .{ .kind = .database, .name = "created" }, .create, "{}");
    defer result.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 201), result.status);
    const parsed = try std.json.parseFromSlice(Database, std.testing.allocator, result.body, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(u64, 7), parsed.value.database_id);
}

test "system catalog mutation preserves non-admission proof without marking reads or unknown outcomes" {
    const Source = struct {
        err: anyerror,
        fn systemCatalog(self: @This(), _: std.mem.Allocator, _: operation.RequestContext, _: @import("../system_catalog/server_call.zig").Call) ![]const u8 {
            return self.err;
        }
    };
    for ([_]anyerror{ error.NotLeader, error.ProposalDropped, error.LeaderTransferInProgress, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.MetadataLinearizableReadTimeout }) |err| {
        var mutation = try execute(Source{ .err = err }, std.testing.allocator, .{}, .{ .kind = .database, .name = "owned" }, .create, "{}");
        defer mutation.deinit(std.testing.allocator);
        try std.testing.expectEqual(metadata_authority.isMutationNotAdmittedError(err), mutation.metadata_mutation_not_admitted);
        if (mutation.metadata_mutation_not_admitted) try std.testing.expectEqual(@as(u16, 503), mutation.status);
        const expected: ?metadata_authority.MutationOutcome = switch (err) {
            error.MetadataMutationNotApplied => .not_applied,
            error.MetadataMutationOutcomeUnknown => .unknown,
            else => null,
        };
        try std.testing.expectEqual(expected, mutation.metadata_mutation_outcome);
        if (expected != null) try std.testing.expectEqual(@as(u16, 503), mutation.status);
        var read = try execute(Source{ .err = err }, std.testing.allocator, .{}, .{ .kind = .database, .name = "owned" }, null, "");
        defer read.deinit(std.testing.allocator);
        try std.testing.expect(!read.metadata_mutation_not_admitted);
        try std.testing.expect(read.metadata_mutation_outcome != .not_applied);
    }
}

fn sourceValue(a: std.mem.Allocator, resource: domain.Resource) !std.json.Value {
    const source = try ant_json.parseFromSliceLeaky(ant_json.Value, a, resource.source_json, .{});
    return ant_json.parseFromSliceLeaky(ant_json.Value, a, try std.json.Stringify.valueAlloc(a, .{ .source_id = resource.id, .name = resource.name, .source = source }, .{}), .{});
}
