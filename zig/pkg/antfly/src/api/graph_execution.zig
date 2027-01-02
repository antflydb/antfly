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

//! Shared authenticated Cypher entry point for transports and SQL hosts.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const cypher = @import("cypher");
const server_mod = @import("http_server.zig");
const local = @import("antfly_local_sources");
const domain = local.system_catalog_domain;
const operation = local.api_operation;
const port = local.storage_statement_read_fence;

pub const WriteOutcome = enum { not_started, aborted, committed, unknown };
pub fn readDomains(a: std.mem.Allocator, graph: cypher.catalog.Graph, query: cypher.ast.Query, parameters: []const cypher.value.Entry, context: operation.RequestContext) !cypher.read_domains.Plan {
    return readDomainsWithBudget(a, graph, query, parameters, context, null);
}
pub fn readDomainsWithBudget(a: std.mem.Allocator, graph: cypher.catalog.Graph, query: cypher.ast.Query, parameters: []const cypher.value.Entry, context: operation.RequestContext, budget: ?*cypher.read_domains.Budget) !cypher.read_domains.Plan {
    return readDomainsForTables(a, graph, query, parameters, context, budget, null);
}
pub fn readDomainsForTables(a: std.mem.Allocator, graph: cypher.catalog.Graph, query: cypher.ast.Query, parameters: []const cypher.value.Entry, context: operation.RequestContext, budget: ?*cypher.read_domains.Budget, prunable_tables: ?*const cypher.read_domains.TableSet) !cypher.read_domains.Plan {
    return cypher.read_domains.plan(a, graph, query, parameters, .{ .budget = budget, .prunable_tables = prunable_tables, .checkpoint = .{ .ptr = &context, .call = struct {
        fn check(ptr: *const anyopaque) !void {
            const current: *const operation.RequestContext = @ptrCast(@alignCast(ptr));
            try current.ensureActive();
        }
    }.check } });
}

/// Shared operator ceilings for text queries and SQL GRAPH_TABLE execution.
pub fn limits(server: *const server_mod.ApiHttpServer) cypher.runtime.Limits {
    const ceilings = server.cfg.graph_execution_limits;
    return .{ .memory_bytes = ceilings.max_retained_state_bytes, .scanned_anchors = ceilings.max_scanned_anchors, .explored_edges = ceilings.max_explored_edges, .intermediate_states = ceilings.max_intermediate_states };
}

pub fn captureRoleRevision(identity: ?server_mod.AuthenticatedIdentity) !?u64 {
    const principal = identity orelse return null;
    const manager = principal.live_user_manager orelse return null;
    return try manager.validateRoleRevision(principal.username, principal.roles, null);
}

pub fn execute(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, body: []const u8, diagnostic: *cypher.compiler.Diagnostic, write_outcome: *WriteOutcome) ![]u8 {
    return (try executeForDelivery(a, server, identity, context, name, body, diagnostic, write_outcome)).body;
}

// Keep the reconciliation fields separate from the (potentially large)
// encoded result. A transport can withhold RETURN data after revocation
// without reparsing it or suggesting that an accepted write can be replayed.
pub const Delivery = struct {
    body: []u8,
    receipt: ?struct {
        transaction_id: [32]u8,
        status: @import("graph_write_receipt.zig").Status,
        graph_incarnation: u64,
        graph_revision: u64,
    } = null,
};

pub fn executeForDelivery(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, body: []const u8, diagnostic: *cypher.compiler.Diagnostic, write_outcome: *WriteOutcome) !Delivery {
    return executeBound(a, server, identity, context, name, body, diagnostic, write_outcome, null);
}

/// A statement defect or budget stop the agent `reason` tool may show its
/// model. Authorization, catalog and availability failures are not listed:
/// they end the request instead of becoming repair feedback.
pub const AgentRejection = struct { code: []const u8, message: []const u8, budget: bool };

pub fn agentRejection(err: anyerror, diagnostic: cypher.compiler.Diagnostic) ?AgentRejection {
    const budget = switch (err) {
        error.CypherResponseTooLarge, error.CypherMemoryBudgetExceeded, error.CypherAnchorBudgetExceeded, error.CypherEdgeBudgetExceeded, error.CypherStateBudgetExceeded, error.DeadlineExceeded => true,
        error.OutOfMemory, error.Canceled => return null,
        else => if (httpStatus(err) != 400) return null else false,
    };
    return .{ .code = @errorName(err), .message = if (diagnostic.message.len != 0) diagnostic.message else errorMessage(err, .not_started), .budget = budget };
}

/// Rule text a `reason` request supplies with its graph.
pub const AgentRules = struct { text: []const u8, key_property: []const u8 = "id" };

pub const AgentStatement = union(enum) {
    /// Encoded GraphQueryResult, owned by the caller's allocator.
    result: []u8,
    /// The statement has write clauses or is an EXPLAIN/PROFILE.
    not_read_only,
};

/// One read-only statement for the agent `reason` tool. The model supplies
/// the query text only: no parameters, limits or write request ID. Graph,
/// table and row authorization are those of an ordinary graph query.
pub fn executeReadOnlyForAgent(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, rules: ?AgentRules, statement: []const u8, diagnostic: *cypher.compiler.Diagnostic) !AgentStatement {
    if (!validGraphName(name)) return error.CatalogNotFound;
    const body = if (rules) |given|
        try std.json.Stringify.valueAlloc(a, .{ .query = statement, .rules = given.text, .rules_key_property = given.key_property }, .{})
    else
        try std.json.Stringify.valueAlloc(a, .{ .query = statement }, .{});
    defer a.free(body);
    {
        var compiled = try cypher.compiler.compile(a, statement, .{}, diagnostic);
        defer compiled.deinit();
        if (cypher.runtime.queryHasWrites(compiled.query) or compiled.query.explain or compiled.query.profile) return .not_read_only;
    }
    var outcome: WriteOutcome = .not_started;
    return .{ .result = (try executeBound(a, server, identity, context, name, body, diagnostic, &outcome, null)).body };
}

/// Labels and relationships of a named graph as JSON, for the agent `reason`
/// tool's prompt. This is catalog metadata under graph read permission; it
/// contains no row data. A label also lists the properties its table
/// declares when the caller may read that table, so the model does not have
/// to spend a query discovering them.
pub fn describeForAgent(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, rules: ?AgentRules) ![]u8 {
    try context.ensureActive();
    if (!validGraphName(name)) return error.CatalogNotFound;
    if (identity.*) |principal| {
        if (!server_mod.permissionsAllow(principal.permissions, .graph, name, .read)) return error.Forbidden;
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const selection = try GraphSelection.read(scratch, server, context, name);
    const graph = try domain.graphForExecution(scratch, selection.record);
    const schemas = try scratch.alloc(?[]const u8, graph.labels.len);
    @memset(schemas, null);
    // Properties are a convenience. A catalog that cannot supply definitions
    // leaves them out; the statement itself still runs under the full checks.
    const snapshot: ?domain.ResolvedMany = selection.resolve(scratch, server, context, true) catch |err| switch (err) {
        error.OutOfMemory, error.Canceled => return err,
        else => null,
    };
    if (snapshot) |resolved| for (schemas, selection.positions) |*schema, position| {
        const table = resolved.tables[position] orelse continue;
        table.requireRequestAccess(context.native_service, context.sql_relation_owner) catch continue;
        const definition = table.query_definition orelse continue;
        if (identity.*) |principal| {
            if (!server_mod.permissionsAllow(principal.permissions, .table, try selection.targets[position].resourceNameAlloc(scratch), .read)) continue;
        }
        schema.* = definition.schema_json;
    };
    var derived: []const DescribedPredicate = &.{};
    const active: ?AgentRules = rules orelse if (graph.rules) |text| AgentRules{ .text = text, .key_property = graph.rules_key_property } else null;
    if (active) |given| {
        var diagnostic: cypher.compiler.Diagnostic = .{};
        const admitted = try cypher.rule_expansion.admit(scratch, graph, given.text, given.key_property, &diagnostic);
        derived = try describedPredicates(scratch, admitted);
    }
    return describeGraphAlloc(a, scratch, graph, schemas, derived, if (active) |given| given.text else null);
}

/// A predicate the request's rules derive, as the model may use it.
const DescribedPredicate = struct { name: []const u8, use_as: []const u8, uses_negation: bool };

fn describedPredicates(scratch: std.mem.Allocator, admitted: cypher.rule_expansion.Admitted) ![]const DescribedPredicate {
    var out: std.ArrayList(DescribedPredicate) = .empty;
    for (admitted.analysis.predicates) |predicate| {
        if (predicate.origin != .derived or predicate.arity > 2) continue;
        try out.append(scratch, .{ .name = predicate.name, .use_as = if (predicate.arity == 2) "relationship" else "label", .uses_negation = predicate.uses_negation });
    }
    return out.items;
}

/// Checks a rule program against a named graph and, when the chosen
/// predicate can be rewritten into one statement, runs it. Nothing is stored.
/// A rejected program returns `error.InvalidRule` with the span and message
/// in `diagnostic`; the span indexes the request's `rules` text.
pub fn previewRules(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, body: []const u8, diagnostic: *cypher.compiler.Diagnostic, write_outcome: *WriteOutcome) !Delivery {
    try context.ensureActive();
    if (!validGraphName(name)) return error.CatalogNotFound;
    if (identity.*) |principal| {
        if (!server_mod.permissionsAllow(principal.permissions, .graph, name, .read)) return error.Forbidden;
    }
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Request = struct { rules: []const u8, predicate: []const u8, key_property: []const u8 = "id", limits: ?std.json.Value = null };
    const request = std.json.parseFromSliceLeaky(Request, scratch, body, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => {
            diagnostic.* = .{ .message = "A rule preview needs `rules` and `predicate`, with optional `key_property` and `limits`." };
            return error.InvalidRulePreviewRequest;
        },
    };

    const selection = try GraphSelection.read(scratch, server, context, name);
    const graph = try domain.graphForExecution(scratch, selection.record);
    var base: std.ArrayList(cypher.rules.BasePredicate) = .empty;
    for (graph.labels) |label| try base.append(scratch, .{ .name = label.name, .arity = 1 });
    for (graph.relationships) |relationship| try base.append(scratch, .{ .name = relationship.name, .arity = 2 });

    var rule_diagnostic: cypher.rules.Diagnostic = .{};
    const preview = previewPlan(scratch, request.rules, request.predicate, request.key_property, base.items, &rule_diagnostic) catch |err| switch (err) {
        error.InvalidRule => {
            diagnostic.* = .{ .span = .{ .start = rule_diagnostic.span.start, .end = rule_diagnostic.span.end }, .message = rule_diagnostic.message };
            return err;
        },
        else => return err,
    };

    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    try out.appendSlice(a, preview.header);
    if (preview.cypher) |statement| {
        const query = try std.json.Stringify.valueAlloc(scratch, .{ .query = statement, .limits = request.limits }, .{ .emit_null_optional_fields = false });
        const delivery = try executeBound(scratch, server, identity, context, name, query, diagnostic, write_outcome, null);
        try out.appendSlice(a, ",\"result\":");
        try out.appendSlice(a, delivery.body);
    }
    try out.append(a, '}');
    return .{ .body = try out.toOwnedSlice(a) };
}

const RulePreview = struct {
    /// The response object without its closing brace and without `result`.
    header: []const u8,
    /// Null when the predicate cannot run as one statement.
    cypher: ?[]const u8,
};

fn previewPlan(scratch: std.mem.Allocator, rules: []const u8, predicate: []const u8, key_property: []const u8, base: []const cypher.rules.BasePredicate, diagnostic: *cypher.rules.Diagnostic) !RulePreview {
    const program = try cypher.rules.parse(scratch, rules, .{}, diagnostic);
    const analysis = try cypher.rules.analyze(scratch, program, base, diagnostic);
    if (analysis.find(predicate) == null) {
        diagnostic.* = .{ .message = "the predicate to preview is not defined by these rules or stored in the graph" };
        return error.InvalidRule;
    }
    const Described = struct { name: []const u8, arity: usize, origin: cypher.rules.analysis.Origin, stratum: u32, recursion: cypher.rules.analysis.Recursion, uses_negation: bool };
    const described = try scratch.alloc(Described, analysis.predicates.len);
    for (analysis.predicates, described) |entry, *out| out.* = .{ .name = entry.name, .arity = entry.arity, .origin = entry.origin, .stratum = entry.stratum, .recursion = entry.recursion, .uses_negation = entry.uses_negation };

    var reason: ?[]const u8 = null;
    const plan: ?cypher.rules.Plan = cypher.rules.lower(scratch, program, analysis, predicate, .{ .key_property = key_property }, diagnostic) catch |err| switch (err) {
        error.OutOfMemory => return err,
        error.NotLowerable => not_lowered: {
            reason = diagnostic.message;
            break :not_lowered null;
        },
    };
    const encoded = try std.json.Stringify.valueAlloc(scratch, .{
        .predicate = predicate,
        .evaluation = if (plan != null) "query_time" else "fixpoint_required",
        .reason = reason,
        .cypher = if (plan) |lowered| lowered.cypher else null,
        .branches = if (plan) |lowered| lowered.branches else null,
        .predicates = described,
    }, .{ .emit_null_optional_fields = false });
    return .{ .header = encoded[0 .. encoded.len - 1], .cypher = if (plan) |lowered| lowered.cypher else null };
}

test "rule preview describes the program and the statement it lowers to" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const base = [_]cypher.rules.BasePredicate{ .{ .name = "LEADS" }, .{ .name = "PART_OF" }, .{ .name = "Departed", .arity = 1 } };
    var diagnostic: cypher.rules.Diagnostic = .{};

    const lowered = try previewPlan(arena.allocator(), "owner(S, P) :- 'PART_OF'(S, T), 'LEADS'(P, T), not 'Departed'(P).", "owner", "id", &base, &diagnostic);
    try std.testing.expect(std.mem.indexOf(u8, lowered.cypher.?, "NOT EXISTS { MATCH (v1:Departed)") != null);
    try std.testing.expect(std.mem.startsWith(u8, lowered.header, "{\"predicate\":\"owner\",\"evaluation\":\"query_time\",\"cypher\":\"MATCH "));
    try std.testing.expect(std.mem.indexOf(u8, lowered.header, "{\"name\":\"owner\",\"arity\":2,\"origin\":\"derived\",\"stratum\":1,\"recursion\":\"none\",\"uses_negation\":true}") != null);
    // The statement the preview would run is one the graph language accepts.
    var cypher_diagnostic: cypher.compiler.Diagnostic = .{};
    var compiled = try cypher.compiler.compile(std.testing.allocator, lowered.cypher.?, .{}, &cypher_diagnostic);
    compiled.deinit();

    const recursive = try previewPlan(arena.allocator(), "chain(X, Y) :- 'LEADS'(X, Y).\nchain(X, Z) :- 'LEADS'(X, Y), chain(Y, Z).", "chain", "id", &base, &diagnostic);
    try std.testing.expect(recursive.cypher == null);
    try std.testing.expect(std.mem.indexOf(u8, recursive.header, "\"evaluation\":\"fixpoint_required\",\"reason\":\"recursive rules need") != null);

    try std.testing.expectError(error.InvalidRule, previewPlan(arena.allocator(), "owner(S, P) :- heads(P, S).", "owner", "id", &base, &diagnostic));
    try std.testing.expectEqualStrings("unknown predicate", diagnostic.message);
    try std.testing.expectError(error.InvalidRule, previewPlan(arena.allocator(), "owner(S, P) :- 'LEADS'(P, S).", "absent", "id", &base, &diagnostic));
}

/// Properties listed per label. A wide table is cut off instead of crowding
/// the prompt; the model can still read any property by name.
const max_described_properties = 64;
const DescribedProperty = struct { name: []const u8, type: ?[]const u8 = null };

/// Declared top-level properties of a table schema, in declaration order.
/// A schema that declares none, or that cannot be read, yields an empty list.
fn describedProperties(scratch: std.mem.Allocator, schema_json: []const u8) ![]const DescribedProperty {
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, scratch, schema_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return &.{},
    };
    if (parsed != .object) return &.{};
    const documents = parsed.object.get("document_schemas") orelse return &.{};
    if (documents != .object) return &.{};
    var out: std.ArrayList(DescribedProperty) = .empty;
    var types = documents.object.iterator();
    while (types.next()) |entry| {
        if (entry.value_ptr.* != .object) continue;
        const schema = entry.value_ptr.object.get("schema") orelse continue;
        if (schema != .object) continue;
        const properties = schema.object.get("properties") orelse continue;
        if (properties != .object) continue;
        var fields = properties.object.iterator();
        next: while (fields.next()) |field| {
            if (out.items.len == max_described_properties) return out.items;
            for (out.items) |seen| if (std.mem.eql(u8, seen.name, field.key_ptr.*)) continue :next;
            const kind: ?[]const u8 = if (field.value_ptr.* == .object) kind: {
                const declared = field.value_ptr.object.get("type") orelse break :kind null;
                break :kind if (declared == .string) declared.string else null;
            } else null;
            try out.append(scratch, .{ .name = field.key_ptr.*, .type = kind });
        }
    }
    return out.items;
}

fn describeGraphAlloc(a: std.mem.Allocator, scratch: std.mem.Allocator, graph: cypher.catalog.Graph, schemas: []const ?[]const u8, derived: []const DescribedPredicate, rules: ?[]const u8) ![]u8 {
    const Label = struct { label: []const u8, table: []const u8, properties: ?[]const DescribedProperty = null };
    const Relationship = struct { type: []const u8, from: []const u8, to: []const u8 };
    const labels = try scratch.alloc(Label, graph.labels.len);
    for (graph.labels, labels, schemas) |label, *out, schema| {
        out.* = .{ .label = label.name, .table = if (label.logical_table.len != 0) label.logical_table else label.table };
        const properties = try describedProperties(scratch, schema orelse continue);
        if (properties.len != 0) out.properties = properties;
    }
    const relationships = try scratch.alloc(Relationship, graph.relationships.len);
    for (graph.relationships, relationships) |relationship, *out| out.* = .{ .type = relationship.name, .from = relationship.source_label, .to = relationship.target_label };
    return std.json.Stringify.valueAlloc(a, .{ .labels = labels, .relationships = relationships, .derived = if (derived.len != 0) derived else null, .rules = rules }, .{ .emit_null_optional_fields = false });
}

test "agent graph description lists labels, declared properties and relationships" {
    const graph = cypher.catalog.Graph{
        .name = "org",
        .incarnation = 1,
        .revision = 1,
        .labels = &.{ .{ .name = "Person", .table = "physical_people", .logical_table = "people" }, .{ .name = "Team", .table = "teams" } },
        .relationships = &.{.{ .name = "LEADS", .index = "edges", .source_label = "Person", .target_label = "Team", .stored_type = "leads" }},
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    // The first table declares columns; the second is schemaless, so its
    // label carries no property list instead of an empty one.
    const encoded = try describeGraphAlloc(std.testing.allocator, arena.allocator(), graph, &.{
        "{\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"name\":{\"type\":\"keyword\",\"nullable\":true},\"joined\":{\"type\":[\"integer\",\"null\"]}}}}}}",
        "{\"document_schemas\":{\"doc\":{\"schema\":{\"type\":\"object\",\"additionalProperties\":true}}}}",
    }, &.{}, null);
    defer std.testing.allocator.free(encoded);
    try std.testing.expectEqualStrings(
        \\{"labels":[{"label":"Person","table":"people","properties":[{"name":"name","type":"keyword"},{"name":"joined"}]},{"label":"Team","table":"teams"}],"relationships":[{"type":"LEADS","from":"Person","to":"Team"}]}
    , encoded);
    // Without definitions, or with an unreadable one, the description still
    // names every label.
    const bare = try describeGraphAlloc(std.testing.allocator, arena.allocator(), graph, &.{ null, "not json" }, &.{}, null);
    defer std.testing.allocator.free(bare);
    // Derived predicates are listed with how a statement may use them, and
    // the rule text is included so the model can read what they mean.
    var rule_diagnostic: cypher.compiler.Diagnostic = .{};
    const rule_text = "lead(P) :- 'LEADS'(P, _).\nleads_with(A, B) :- 'LEADS'(A, T), 'LEADS'(B, T), not 'Team'(A).";
    const admitted = try cypher.rule_expansion.admit(arena.allocator(), graph, rule_text, "id", &rule_diagnostic);
    const with_rules = try describeGraphAlloc(std.testing.allocator, arena.allocator(), graph, &.{ null, null }, try describedPredicates(arena.allocator(), admitted), rule_text);
    defer std.testing.allocator.free(with_rules);
    try std.testing.expect(std.mem.indexOf(u8, with_rules, "\"derived\":[{\"name\":\"lead\",\"use_as\":\"label\",\"uses_negation\":false},{\"name\":\"leads_with\",\"use_as\":\"relationship\",\"uses_negation\":true}],\"rules\":\"lead(P)") != null);
    try std.testing.expectEqualStrings(
        \\{"labels":[{"label":"Person","table":"people"},{"label":"Team","table":"teams"}],"relationships":[{"type":"LEADS","from":"Person","to":"Team"}]}
    , bare);
    var wide: std.ArrayList(u8) = .empty;
    try wide.appendSlice(arena.allocator(), "{\"document_schemas\":{\"row\":{\"schema\":{\"properties\":{");
    for (0..max_described_properties + 3) |index| try wide.print(arena.allocator(), "{s}\"c{d}\":{{}}", .{ if (index == 0) "" else ",", index });
    try wide.appendSlice(arena.allocator(), "}}}}}");
    try std.testing.expectEqual(@as(usize, max_described_properties), (try describedProperties(arena.allocator(), wide.items)).len);
}

test "agent rejections cover statement defects and budgets, not authorization" {
    var diagnostic: cypher.compiler.Diagnostic = .{};
    try std.testing.expect(agentRejection(error.Forbidden, diagnostic) == null);
    try std.testing.expect(agentRejection(error.CatalogNotFound, diagnostic) == null);
    try std.testing.expect(agentRejection(error.UnknownGroup, diagnostic) == null);
    try std.testing.expect(agentRejection(error.OutOfMemory, diagnostic) == null);
    try std.testing.expect(agentRejection(error.Canceled, diagnostic) == null);
    try std.testing.expect(agentRejection(error.CypherStateBudgetExceeded, diagnostic).?.budget);
    try std.testing.expect(agentRejection(error.DeadlineExceeded, diagnostic).?.budget);
    const defect = agentRejection(error.UnsupportedCypherFeature, diagnostic).?;
    try std.testing.expect(!defect.budget);
    try std.testing.expectEqualStrings("UnsupportedCypherFeature", defect.code);
    diagnostic.message = "unknown label";
    try std.testing.expectEqualStrings("unknown label", agentRejection(error.UnsupportedCypherFeature, diagnostic).?.message);
}

pub const ContextSource = struct { source_id: u64, source_name: []const u8 };
pub const ContextFootprint = struct {
    graph_id: u64,
    graph_revision: u64,
    sources: []const u64,
    binding_digest: [32]u8,

    fn validate(self: @This(), name: []const u8) !void {
        if (!validGraphName(name) or self.graph_id == 0 or self.graph_revision == 0 or
            self.sources.len == 0 or self.sources.len > 64 or std.mem.allEqual(u8, &self.binding_digest, 0)) return error.InvalidDependencyState;
        var previous: u64 = 0;
        for (self.sources) |id| {
            if (id <= previous) return error.InvalidDependencyState;
            previous = id;
        }
    }
};
pub const ContextResult = struct { body: []u8, footprint: ?ContextFootprint };
const ContextCapture = struct { allocator: std.mem.Allocator, source: ContextSource, footprint: ?ContextFootprint = null };

fn validGraphName(name: []const u8) bool {
    return name.len != 0 and name.len <= 255 and std.unicode.utf8ValidateSlice(name);
}

/// The caller owns result bytes in scratch and the source IDs in a. A null
/// footprint preserves the producer result without granting a later audience.
pub fn executeForContext(a: std.mem.Allocator, scratch: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, body: []const u8, source: ContextSource, diagnostic: *cypher.compiler.Diagnostic) !ContextResult {
    var capture = ContextCapture{ .allocator = a, .source = source };
    var outcome: WriteOutcome = .not_started;
    const delivery = try executeBound(scratch, server, identity, context, name, body, diagnostic, &outcome, &capture);
    return .{ .body = delivery.body, .footprint = capture.footprint };
}

fn executeBound(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, body: []const u8, diagnostic: *cypher.compiler.Diagnostic, write_outcome: *WriteOutcome, capture: ?*ContextCapture) !Delivery {
    try context.ensureActive();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var request = try cypher.request.Request.parse(scratch, body, limits(server));
    defer request.deinit();
    var compiled = try cypher.compiler.compile(scratch, request.query, .{}, diagnostic);
    defer compiled.deinit();
    const writes = cypher.runtime.queryHasWrites(compiled.query);
    if (capture != null and (writes or compiled.query.explain)) return error.UnsupportedContextPredicate;
    const role_revision = try captureRoleRevision(identity.*);
    if (identity.*) |principal| {
        if (!server_mod.permissionsAllow(principal.permissions, .graph, name, .read) or (writes and !compiled.query.explain and !server_mod.permissionsAllow(principal.permissions, .graph, name, .write))) return error.Forbidden;
    }
    if (writes and !compiled.query.explain) if (request.write_request_id) |encoded| {
        const id = try @import("distributed_txn.zig").parseTxnIdHex(encoded);
        if (server.txn_sessions.hasSession(a, id) catch |err| {
            write_outcome.* = .unknown;
            return err;
        }) {
            write_outcome.* = .unknown;
            return error.CypherWriteRequestAlreadyUsed;
        }
    };
    var execution = try server.acquireSqlExecution(writes and !compiled.query.explain);
    defer execution.release();
    const selection = try GraphSelection.read(scratch, server, context, name);
    const record = selection.record;
    var sql: @import("sql/execution/execution.zig").Adapter = .{ .server = server, .identity = identity, .context = context };
    const eligible = capture != null and identity.* != null and validGraphName(name) and selection.targets.len <= 64 and primaryMatch(compiled.query);
    if (eligible) {
        if (sql.context.bound_catalog_incarnation == null)
            sql.context.bound_catalog_incarnation = try selection.incarnation(scratch, server, context);
        if (sql.context.bound_catalog_incarnation != null) sql.revision = selection.revision;
    }
    var tables: std.ArrayList(port.GraphTable) = .empty;
    const resolved = try sql.resolveMany(scratch, selection.targets, if (writes and !compiled.query.explain) .read_write else .read);
    const binding = try selection.bind(scratch, resolved);
    const graph = binding.graph;
    const resolved_record = binding.record;
    var receipt_names: std.StringHashMapUnmanaged([]const u8) = .empty;
    for (resolved, selection.targets) |table, target| {
        var duplicate = false;
        for (tables.items) |existing| if (existing.table_id == table.id) {
            duplicate = true;
            break;
        };
        if (!duplicate and writes and !compiled.query.explain)
            try receipt_names.put(scratch, table.physical_name, try target.resourceNameAlloc(scratch));
        if (!duplicate) try tables.append(scratch, .{ .name = table.physical_name, .table_id = table.id, .schema_version = table.schema_version, .principal_proof = (try sql.rowPolicyProof(scratch, table)) orelse "", .database = target.database, .filter_query_json = (try server_mod.resolveEffectiveRowFilterJson(scratch, identity.*, table.physical_name)) orelse "" });
    }
    // Derived predicates are replaced by conditions over stored labels and
    // relationships before binding, so authorization, read domains and
    // execution see only what the graph stores.
    // Rules in the request replace the ones the graph stores.
    compiled.query = try cypher.rule_expansion.expandFor(scratch, graph, request.rules, request.rules_key_property, compiled.query, diagnostic);
    try cypher.binder.validate(scratch, graph, compiled.query);
    if (writes) compiled.query = try cypher.dependencies.bindFixedEndpoints(scratch, compiled.query, graph);
    var metadata: Metadata = .{ .context = context };
    var provider = metadata.backend();
    var read: ?port.GraphRead = null;
    defer if (read) |value| value.deinit();
    var client: cypher.rpc.Client = undefined;
    var channel: AuthorityChannel = .{ .read_owner = &read, .server = server, .identity = identity, .context = sql.context, .name = name, .record_id = record.id, .index_catalogs = resolved, .tables = tables.items, .writes = writes and !compiled.query.explain, .role_revision = role_revision };
    channel.attribution_allocator = scratch;
    const needed = try cypher.dependencies.required(scratch, compiled.query, graph);
    const domains = try readDomains(scratch, graph, compiled.query, request.parameters, context);
    var read_tables: std.ArrayList(port.GraphTable) = .empty;
    for (tables.items) |table| if (cypher.dependencies.contains(needed, table.name)) {
        var selected = table;
        selected.indexes = if (writes) null else try cypher.dependencies.indexesForTable(scratch, compiled.query, graph, table.name);
        if (!writes) if (domains.table(table.name)) |key_domain| {
            selected.keys = key_domain.keys;
        };
        try read_tables.append(scratch, selected);
    };
    if (!compiled.query.explain and read_tables.items.len != 0) {
        const source = server.table_reads orelse return error.CypherSnapshotRequired;
        var nonce: [32]u8 = undefined;
        try server.embedding_provider_runtime.io.randomSecure(&nonce);
        const now = @import("antfly_platform").time.realtimeNs();
        const normalized = try context.platformDeadline();
        if (writes) {
            const write_source = server.table_writes orelse return error.CypherMutationsUnavailable;
            for (read_tables.items) |table| try write_source.activateRangeTracking(scratch, table.name, context);
        }
        read = try source.openCypherStatement(a, .{ .catalog_json = try std.json.Stringify.valueAlloc(scratch, resolved_record, .{}), .tables = read_tables.items, .partial_graph = needed != null, .cut_id = std.fmt.bytesToHex(nonce, .lower), .expires_ms = now / std.time.ns_per_ms + 30_000, .ttl_now_ns = now, .deadline_ns = normalized.deadline_ns, .cancellation = normalized.cancellation });
        channel.read = &read.?;
        client = .{ .channel = channel.rpcChannel(), .incarnation = graph.incarnation, .revision = graph.revision };
        provider = client.backend();
    }
    provider.index_attribution = .{ .ptr = &channel, .snapshot = AuthorityChannel.indexSnapshot };
    var writer: @import("graph_write_execution.zig").Provider = .{ .server = server, .context = context, .identity = identity, .request_id = request.write_request_id, .receipt_names = receipt_names, .graph = graph, .tables = read_tables.items, .release_read = AuthorityChannel.releaseRead, .channel = channel.rpcChannel() };
    defer if (writer.execution_plan) |*plan| plan.deinit();
    errdefer if (writer.receipt) |receipt| {
        write_outcome.* = switch (receipt.status) {
            .aborted => .aborted,
            .unknown => .unknown,
            .committed, .committed_pending, .committed_repair_required => .committed,
        };
    };
    var overlay: cypher.transaction.Overlay = .{ .lazy = true, .retain_scan_preimages = true, .base = provider, .host = writer.host(), .max_entities = request.limits.intermediate_states, .max_anchors = request.limits.scanned_anchors, .max_edges = request.limits.explored_edges };
    writer.overlay = &overlay;
    if (writes and !compiled.query.explain) provider = overlay.backend();
    var result = execution: {
        if (!writes) try channel.validateAuthority(true);
        channel.guarded_operation = !writes;
        defer channel.guarded_operation = false;
        break :execution try cypher.runtime.execute(a, provider, graph, &compiled, request.parameters, request.limits);
    };
    defer result.deinit();
    // After a durable write decision, revocation must not turn a committed
    // response into an apparent rejection that invites statement replay.
    if (!writes or compiled.query.explain) try channel.validateAuthority(true);
    if (writer.receipt) |write_receipt| {
        if (write_receipt.status == .unknown) result.complete = false;
        const id = std.fmt.bytesToHex(writer.transaction_id.?, .lower);
        return .{
            .body = try cypher.bounded_json.encode(a, result.withCommit(.{ .transaction_id = id, .status = write_receipt.status, .outcome = write_receipt.outcome }), cypher.runtime.max_response_bytes, null),
            .receipt = .{ .transaction_id = id, .status = write_receipt.status, .graph_incarnation = result.graph_incarnation, .graph_revision = result.graph_revision },
        };
    }
    const encoded = try cypher.bounded_json.encode(a, result, cypher.runtime.max_response_bytes, .{ .ptr = &channel, .call = AuthorityChannel.checkpoint });
    errdefer a.free(encoded);
    if (!writes or compiled.query.explain) try channel.validateAuthority(true);
    if (eligible and result.complete and sql.context.bound_catalog_incarnation != null and channel.resolved_search_indexes.count() == 0 and
        primaryLabels(graph) and primaryRead(capture.?.source, resolved, read_tables.items))
    {
        // Capture the actual catalog and primary read, even on an empty
        // result. A graph ID-only authority probe cannot detect alias changes.
        var footprint = try selection.footprint(scratch, sql.context.bound_catalog_incarnation.?, binding.record, resolved);
        try verifyContextFootprint(scratch, server, identity, sql.context, name, footprint);
        footprint.sources = try capture.?.allocator.dupe(u64, footprint.sources);
        capture.?.footprint = footprint;
    }
    return .{ .body = encoded };
}

/// Only a single primary node may supply members. A nested path or procedure
/// can read a second input even when no node from that input is returned.
fn primaryMatch(query: cypher.ast.Query) bool {
    if (query.explain or query.profile or query.unions.len != 0 or query.clauses.len != 2 or
        query.clauses[0].operation != .match or query.clauses[1].operation != .project) return false;
    const pattern = query.clauses[0].operation.match;
    if (pattern.optional or pattern.paths.len != 1) return false;
    const path = pattern.paths[0];
    if (path.alias != null or path.selector != .all or path.nodes.len != 1 or path.edges.len != 0) return false;
    const node = path.nodes[0];
    const alias = node.alias orelse return false;
    if (node.labels.len != 1) return false;
    for (node.properties) |entry| {
        if (!primaryProperty(entry.name) or !primaryScalar(entry.value, alias)) return false;
    }
    if (pattern.predicate) |expr| if (!primaryScalar(expr, alias)) return false;
    const projection = query.clauses[1].operation.project;
    const output = projection.value;
    if (!projection.final or output.items.len != 1 or output.wildcard or output.predicate != null or
        output.items[0].expression.value != .variable or !std.mem.eql(u8, alias, output.items[0].expression.value.variable)) return false;
    for (output.order) |item| if (!primaryScalar(item.expression, alias)) return false;
    if (output.skip) |expr| if (!primaryScalar(expr, alias)) return false;
    if (output.limit) |expr| if (!primaryScalar(expr, alias)) return false;
    return true;
}

fn primaryProperty(name: []const u8) bool {
    return name.len != 0 and name[0] != '_';
}

fn primaryLabels(graph: cypher.catalog.Graph) bool {
    for (graph.labels) |label| {
        for (label.predicate) |entry| if (!primaryProperty(entry.name)) return false;
    }
    return true;
}

fn primaryScalar(expr: *const cypher.ast.Expr, alias: []const u8) bool {
    return switch (expr.value) {
        .literal, .parameter => true,
        .property => |field| primaryProperty(field.name) and field.base.value == .variable and std.mem.eql(u8, field.base.value.variable, alias),
        .unary => |op| primaryScalar(op.operand, alias),
        .binary => |op| primaryScalar(op.left, alias) and primaryScalar(op.right, alias),
        .comparison => |op| for (op.operands) |value| {
            if (!primaryScalar(value, alias)) break false;
        } else true,
        else => false,
    };
}

fn primaryRead(source: ContextSource, resolved: []const local.sql_catalog.Table, reads: []const port.GraphTable) bool {
    if (reads.len != 1 or source.source_id == 0 or source.source_name.len == 0) return false;
    const table = reads[0];
    if (table.table_id != source.source_id or !std.mem.eql(u8, table.name, source.source_name) or
        table.indexes == null or table.indexes.?.len != 0) return false;
    var matched = false;
    for (resolved) |input| {
        if (input.managed_relational != null or input.sql_persistence != null or input.external_base_source != null or
            input.is_partition_parent or input.partition_family != null or input.partition_route != null) return false;
        if (input.id == source.source_id and std.mem.eql(u8, input.physical_name, source.source_name)) matched = true;
    }
    return matched;
}

/// Execution and later delivery must bind the same logical targets, label
/// identities and concrete alias destinations. All slices live in the arena.
const GraphSelection = struct {
    record: domain.Resource,
    revision: u64,
    targets: []const domain.Target,
    positions: []const usize,
    const Bound = struct { record: domain.Resource, graph: cypher.catalog.Graph };

    fn read(a: std.mem.Allocator, server: *server_mod.ApiHttpServer, context: operation.RequestContext, name: []const u8) !GraphSelection {
        const bytes = try server.source.systemCatalog(a, context, .{ .read = .{ .kind = .graph, .name = name } });
        const state = try record_reader.parseFromSliceLeaky(domain.State, a, bytes, .{ .allocate = .alloc_always });
        const record = state.find(.graph, 0, name) orelse return error.CatalogNotFound;
        const graph = try domain.graphForExecution(a, record);
        var targets: std.ArrayList(domain.Target) = .empty;
        const positions = try a.alloc(usize, graph.labels.len);
        for (graph.labels, positions, 0..) |label, *position, label_index| {
            var logical = label;
            logical.table = label.logical_table;
            const target = try domain.graphLabelTarget(state, record.graph_tables[label_index], logical);
            position.* = for (targets.items, 0..) |existing, index| {
                if (std.mem.eql(u8, existing.database, target.database) and std.mem.eql(u8, existing.namespace, target.namespace) and std.mem.eql(u8, existing.table, target.table)) break index;
            } else append: {
                const index = targets.items.len;
                try targets.append(a, target);
                break :append index;
            };
        }
        return .{ .record = record, .revision = state.revision, .targets = targets.items, .positions = positions };
    }

    fn bind(self: GraphSelection, a: std.mem.Allocator, resolved: anytype) !Bound {
        if (resolved.len != self.targets.len) return error.CatalogGenerationChanged;
        const record = try @import("../system_catalog/graph_bindings.zig").resolveAliases(a, self.record, resolved);
        const graph = try domain.graphForExecution(a, record);
        if (graph.labels.len != self.positions.len) return error.CatalogGenerationChanged;
        for (@constCast(graph.labels), self.positions) |*physical, position| {
            const target = self.targets[position];
            const table = resolved[position];
            physical.logical_table = target.table;
            physical.database = target.database;
            physical.namespace = target.namespace;
            if (table.id != physical.table_id or !std.mem.eql(u8, table.physical_name, physical.table)) return error.CatalogGenerationChanged;
        }
        return .{ .record = record, .graph = graph };
    }

    fn resolve(self: GraphSelection, a: std.mem.Allocator, server: *server_mod.ApiHttpServer, context: operation.RequestContext, definitions: bool) !domain.ResolvedMany {
        const request = domain.ResolveMany{ .targets = self.targets, .expected_revision = self.revision, .include_source_epoch = true, .include_query_definitions = definitions };
        const bytes = try server.source.systemCatalog(a, context, .{ .resolve_many = request });
        const result = try record_reader.parseFromSliceLeaky(domain.ResolvedMany, a, bytes, .{ .allocate = .alloc_always });
        try result.validateAuthority(a, request);
        try context.checkCatalogIncarnation(result.source_epoch);
        if (result.revision != self.revision or result.tables.len != self.targets.len) return error.CatalogGenerationChanged;
        return result;
    }

    fn incarnation(self: GraphSelection, a: std.mem.Allocator, server: *server_mod.ApiHttpServer, context: operation.RequestContext) !?[16]u8 {
        const epoch = (try self.resolve(a, server, context, false)).source_epoch orelse return null;
        return epoch.incarnation;
    }

    fn footprint(self: GraphSelection, a: std.mem.Allocator, epoch: [16]u8, bound: domain.Resource, resolved: anytype) !ContextFootprint {
        if (std.mem.allEqual(u8, &epoch, 0) or resolved.len == 0 or resolved.len > 64) return error.CatalogGenerationChanged;
        const ids = try a.alloc(u64, resolved.len);
        const schemas = try a.alloc([32]u8, resolved.len);
        for (resolved, ids, schemas) |table, *id, *schema| {
            id.* = table.id;
            std.crypto.hash.sha2.Sha256.hash(table.schema_json, schema, .{});
        }
        stable_sort.sort(u64, ids, {}, std.sort.asc(u64));
        var count: usize = 0;
        for (ids) |id| {
            if (count != 0 and ids[count - 1] == id) continue;
            ids[count] = id;
            count += 1;
        }
        // Bind both the authored and resolved graph. An alias can be
        // retargeted without changing the graph revision or its physical IDs.
        const result: ContextFootprint = .{
            .graph_id = self.record.id,
            .graph_revision = self.record.graph_revision,
            .sources = ids[0..count],
            .binding_digest = try @import("../system_catalog/catalog_mutations.zig").canonicalDigest("antfly:cypher-context-binding:v1", .{
                .incarnation = epoch,
                .name = self.record.name,
                .graph_id = self.record.id,
                .revision = self.record.graph_revision,
                .definition = self.record.source_json,
                .tables = self.record.graph_tables,
                .indexes = self.record.graph_indexes,
                .targets = self.targets,
                .schemas = schemas,
                .resolved_definition = bound.source_json,
                .resolved_indexes = bound.graph_indexes,
            }),
        };
        try result.validate(self.record.name);
        return result;
    }
};

/// Borrow only the graph sources in a single document's policy cut. A larger
/// union or an unadopted name can use a forward lookup at that same cut.
pub const ContextDefinitions = struct {
    pub const max_tables = 64;
    const Entry = struct {
        id: u64,
        logical: ?[]const u8 = null,
        table: ?*const domain.ResolvedTable = null,
    };
    entries: std.StringArrayHashMapUnmanaged(Entry) = .empty,
    revision: ?u64 = null,
    epoch: @FieldType(domain.ResolvedMany, "source_epoch") = null,

    pub fn select(self: *@This(), a: std.mem.Allocator, physical: []const u8, id: u64) !void {
        if (id == 0 or physical.len == 0) return error.InvalidDependencyState;
        if (self.entries.get(physical)) |known| {
            if (known.id != id) return error.CatalogGenerationChanged;
            return;
        }
        if (self.entries.count() == max_tables) return;
        for (self.entries.values()) |known| if (known.id == id) return error.CatalogGenerationChanged;
        try self.entries.put(a, physical, .{ .id = id });
    }

    pub fn ids(self: *const @This(), names: []const []const u8, buffer: *[max_tables]u64) []const u64 {
        if (self.entries.count() == 0) return &.{};
        var len: usize = 0;
        for (names) |name| if (self.entries.get(name)) |entry| {
            if (std.mem.indexOfScalar(u64, buffer[0..len], entry.id) != null) continue;
            buffer[len] = entry.id;
            len += 1;
        };
        return buffer[0..len];
    }

    fn requireSameCut(self: *const @This(), reply: domain.ResolvedMany) !void {
        const first = self.epoch orelse return error.CatalogGenerationChanged;
        if (self.revision != reply.revision or !first.eql(reply.source_epoch orelse return error.CatalogGenerationChanged))
            return error.CatalogGenerationChanged;
    }

    pub fn observe(self: *@This(), names: []const []const u8, reply: domain.ResolvedMany) !void {
        if (names.len != reply.logical_names.len or names.len != reply.storage_tables.len) return error.InvalidSqlBackendResponse;
        const epoch = reply.source_epoch orelse return error.CatalogGenerationChanged;
        if (epoch.revision == 0 or std.mem.allEqual(u8, &epoch.incarnation, 0)) return error.CatalogGenerationChanged;
        if (self.revision != null) try self.requireSameCut(reply);
        self.revision = reply.revision;
        self.epoch = epoch;
        if (self.entries.count() == 0) return;
        for (names, reply.logical_names, reply.storage_tables) |name, logical, *slot| {
            const entry = self.entries.getPtr(name) orelse continue;
            entry.logical = logical;
            entry.table = if (slot.*) |*table| table else null;
        }
    }

    fn resolve(self: *const @This(), a: std.mem.Allocator, selection: GraphSelection) !?domain.ResolvedMany {
        const epoch = self.epoch orelse return error.CatalogGenerationChanged;
        if (self.revision != selection.revision) return error.CatalogGenerationChanged;
        const tables = try a.alloc(?domain.ResolvedTable, selection.targets.len);
        @memset(tables, null);
        for (selection.record.graph_tables, selection.positions) |label, position| {
            const entry = self.entries.get(label.storage_name) orelse return null;
            const table = entry.table orelse return error.CatalogGenerationChanged;
            if (entry.id != label.table_id or table.table_id != label.table_id or
                !std.mem.eql(u8, table.name, label.storage_name)) return error.CatalogGenerationChanged;
            if (tables[position]) |prior| {
                if (prior.table_id != table.table_id) return error.CatalogGenerationChanged;
                continue;
            }
            // Unadopted physical names lack proof of their forward binding.
            // A bare string match must not skip a possible logical shadow.
            const logical = entry.logical orelse return null;
            const target = try selection.targets[position].resourceNameAlloc(a);
            if (!std.mem.eql(u8, target, logical)) return error.CatalogGenerationChanged;
            if (table.query_definition == null) return error.InvalidSqlBackendResponse;
            tables[position] = table.*;
        }
        return .{ .tables = tables, .revision = selection.revision, .source_epoch = epoch };
    }
};

/// Rebind against current metadata without mutating the consumer's permissions
/// or projecting any physical aliases from the original producing credential.
pub fn verifyContextFootprint(alloc: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, footprint: ContextFootprint) !void {
    return verifyContextFootprintAt(alloc, server, identity, context, name, footprint, null);
}

pub fn verifyContextFootprintAt(alloc: std.mem.Allocator, server: *server_mod.ApiHttpServer, identity: *?server_mod.AuthenticatedIdentity, context: operation.RequestContext, name: []const u8, footprint: ContextFootprint, definitions: ?*const ContextDefinitions) !void {
    try context.ensureActive();
    try footprint.validate(name);
    var caller = identity.* orelse return error.Forbidden;
    caller.catalog_aliases = &.{};
    if (!try server_mod.resourcePermissionCurrentlyAllowed(caller, .graph, name, .read)) return error.Forbidden;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var bound = context;
    if (definitions) |cut| {
        const epoch = cut.epoch orelse return error.CatalogGenerationChanged;
        if (epoch.revision == 0 or std.mem.allEqual(u8, &epoch.incarnation, 0)) return error.CatalogGenerationChanged;
        try context.checkCatalogIncarnation(epoch);
        bound.bound_catalog_incarnation = epoch.incarnation;
    }
    const selection = GraphSelection.read(a, server, bound, name) catch |err| switch (err) {
        error.CatalogNotFound => return error.CatalogGenerationChanged,
        else => return err,
    };
    if (selection.record.id != footprint.graph_id or selection.record.graph_revision != footprint.graph_revision)
        return error.CatalogGenerationChanged;
    const checks = try a.alloc(server_mod.GraphPermissionCheck, selection.targets.len + 1);
    checks[0] = .{ .resource_type = .graph, .resource = name, .permission_type = .read };
    for (selection.targets, checks[1..]) |target, *check| {
        check.* = .{ .resource_type = .table, .resource = try target.resourceNameAlloc(a), .permission_type = .read };
    }
    const captured = if (definitions) |cut| try cut.resolve(a, selection) else null;
    const snapshot = captured orelse try selection.resolve(a, server, bound, true);
    // The forward fallback can observe a different physical revision even
    // when graph identity, logical revision and schema bytes are unchanged.
    if (definitions) |cut| try cut.requireSameCut(snapshot);
    const epoch = snapshot.source_epoch orelse return error.CatalogGenerationChanged;
    const Table = struct { id: u64, physical_name: []const u8, schema_json: []const u8, index_catalog_json: []const u8 };
    const resolved = try a.alloc(Table, selection.targets.len);
    for (resolved, snapshot.tables) |*out, candidate| {
        const table = candidate orelse return error.CatalogGenerationChanged;
        try table.requireRequestAccess(context.native_service, context.sql_relation_owner);
        const definition = table.query_definition orelse return error.CatalogGenerationChanged;
        if (table.table_id == 0 or table.table_id != definition.table_id or table.managed_relational != null or
            table.sql_persistence != null or table.partition_family != null or definition.storage_engine != .local) return error.CatalogGenerationChanged;
        out.* = .{ .id = table.table_id, .physical_name = table.name, .schema_json = definition.schema_json, .index_catalog_json = definition.indexes_json };
    }
    const binding = try selection.bind(a, resolved);
    if (!primaryLabels(binding.graph)) return error.CatalogGenerationChanged;
    const current = try selection.footprint(a, epoch.incarnation, binding.record, resolved);
    if (!std.mem.eql(u64, current.sources, footprint.sources) or !std.mem.eql(u8, &current.binding_digest, &footprint.binding_digest)) return error.CatalogGenerationChanged;
    if (!try server_mod.resourcePermissionsCurrentlyAllowed(a, caller, checks)) return error.Forbidden;
    try context.ensureActive();
}

pub const AuthorityChannel = struct {
    pub fn rpcChannel(self: *AuthorityChannel) cypher.rpc.Channel {
        return .{ .ptr = self, .call = invoke, .typed = invokeTyped, .checkpoint = checkpoint, .owner_local = false };
    }
    server: *server_mod.ApiHttpServer,
    identity: *?server_mod.AuthenticatedIdentity,
    context: operation.RequestContext,
    name: []const u8,
    record_id: u64,
    tables: []const port.GraphTable,
    index_catalogs: []const local.sql_catalog.Table = &.{},
    search_reads: ?server_mod.ApiHttpServer.StatementSearchReads = null,
    resolved_search_indexes: std.StringHashMapUnmanaged(void) = .empty,
    attribution_allocator: ?std.mem.Allocator = null,
    attribution_sink: ?cypher.backend.IndexObserver = null,
    writes: bool,
    read: ?*port.GraphRead = null,
    read_owner: ?*?port.GraphRead = null,
    last_authority_check: ?u64 = null,
    catalog_guard: ?struct { ptr: *anyopaque, call: *const fn (*anyopaque, std.mem.Allocator) anyerror!void } = null,
    /// Read statements and SQL pages have authoritative guards at both ends.
    /// Internal RPCs share that boundary; long operations still refresh guards.
    guarded_operation: bool = false,
    role_revision: ?u64 = null,
    fn indexSnapshot(ptr: *anyopaque, a: std.mem.Allocator) ![]const []const u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const result = try a.alloc([]const u8, self.resolved_search_indexes.count());
        var initialized: usize = 0;
        errdefer {
            for (result[0..initialized]) |name| a.free(name);
            a.free(result);
        }
        var names = self.resolved_search_indexes.keyIterator();
        for (result) |*name| {
            name.* = try a.dupe(u8, names.next().?.*);
            initialized += 1;
        }
        return result;
    }
    fn releaseRead(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.read = null;
        if (self.read_owner) |owner| {
            const retained = owner.*;
            owner.* = null;
            if (retained) |read| read.deinit();
        }
    }
    pub fn checkpoint(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.validateAuthority(false);
    }
    pub fn validateAuthority(self: *@This(), force: bool) !void {
        try self.validateBoundary(if (force) .operation else .checkpoint);
    }
    // Provider attempts and owner handoffs must not reuse a recent page
    // guard. A retry or a cache hit can follow revocation immediately.
    fn validateSearch(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.validateBoundary(.search);
        try self.context.ensureActive();
    }
    fn validateBoundary(self: *@This(), boundary: enum { checkpoint, operation, search }) !void {
        try self.context.ensureActive();
        const now = @import("antfly_platform").time.monotonicNs();
        if (self.role_revision) |revision| {
            const principal = self.identity.* orelse return error.Forbidden;
            const manager = principal.live_user_manager orelse return error.Forbidden;
            self.role_revision = try manager.validateRoleRevision(principal.username, principal.roles, revision);
        }
        if (boundary == .checkpoint or (boundary == .operation and self.guarded_operation)) {
            if (self.last_authority_check) |last| if (now -| last < 10 * std.time.ns_per_ms) return;
        }
        var arena = std.heap.ArenaAllocator.init(self.server.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        if (self.search_reads) |*reads| try reads.revalidate(a, self.server, self.identity.*, try self.context.platformDeadline());
        if (self.catalog_guard) |guard| {
            try guard.call(guard.ptr, a);
            self.last_authority_check = @import("antfly_platform").time.monotonicNs();
            return;
        }
        var checks: std.ArrayList(server_mod.GraphPermissionCheck) = .empty;
        try checks.append(a, .{ .resource_type = .graph, .resource = self.name, .permission_type = .read });
        if (self.writes) try checks.append(a, .{ .resource_type = .graph, .resource = self.name, .permission_type = .write });
        for (self.tables) |table| {
            try checks.append(a, .{ .resource_type = .table, .resource = table.name, .permission_type = .read });
            if (self.writes) try checks.append(a, .{ .resource_type = .table, .resource = table.name, .permission_type = .write });
        }
        if (!try server_mod.resourcePermissionsCurrentlyAllowed(a, self.identity.*, checks.items)) return error.Forbidden;
        if (self.server.source.supports(.graph_authority_probe)) {
            const bytes = try self.server.source.systemCatalog(a, self.context, .{ .graph_authority = .{ .name = self.name, .graph_id = self.record_id } });
            const reply = try record_reader.parseFromSliceLeaky(@import("../system_catalog/server_call.zig").GraphAuthorityResult, a, bytes, .{});
            if (!reply.present) return error.CatalogGenerationChanged;
            self.last_authority_check = @import("antfly_platform").time.monotonicNs();
            return;
        }
        const bytes = try self.server.source.systemCatalog(a, self.context, .{ .read = .{ .kind = .graph, .name = self.name } });
        const state = try record_reader.parseFromSliceLeaky(domain.State, a, bytes, .{});
        const record = state.find(.graph, 0, self.name) orelse return error.CatalogGenerationChanged;
        if (record.id != self.record_id) return error.CatalogGenerationChanged;
        self.last_authority_check = @import("antfly_platform").time.monotonicNs();
    }
    fn ownerFailure(self: *@This(), op: cypher.rpc.Operation, failure: anyerror) anyerror {
        if (op != .search or local.api_query_response.permissionFailure(failure)) return failure;
        validateSearch(self) catch |err| return err;
        return failure;
    }
    pub fn invokeTyped(ptr: *anyopaque, a: std.mem.Allocator, request: cypher.rpc.Request) !cypher.rpc.Reply {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.validateAuthority(true);
        var arena = std.heap.ArenaAllocator.init(cypher.backend.reclaimingAllocator(a));
        defer arena.deinit();
        var prepared = request;
        if (prepared.operation == .search) {
            try self.prepareSearch(arena.allocator(), &prepared);
            try validateSearch(self);
        }
        const result = (self.read orelse return error.CypherSnapshotRequired).invokeTyped(a, prepared) catch |err| return self.ownerFailure(prepared.operation, err);
        if (prepared.operation == .search) try validateSearch(self) else try self.validateAuthority(true);
        return result;
    }
    pub fn invoke(ptr: *anyopaque, a: std.mem.Allocator, body: []const u8) ![]u8 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.validateAuthority(true);
        var request = try record_reader.parseFromSlice(cypher.rpc.Request, a, body, .{});
        defer request.deinit();
        var prepared_body: ?[]u8 = null;
        defer if (prepared_body) |encoded| a.free(encoded);
        if (request.value.operation == .search) {
            var scratch = std.heap.ArenaAllocator.init(a);
            defer scratch.deinit();
            const owned = scratch.allocator();
            try self.prepareSearch(owned, &request.value);
            prepared_body = try std.json.Stringify.valueAlloc(a, request.value, .{});
            try validateSearch(self);
        }
        const result = (self.read orelse return error.CypherSnapshotRequired).invoke(a, prepared_body orelse body) catch |err| return self.ownerFailure(request.value.operation, err);
        errdefer a.free(result);
        if (request.value.operation == .search) try validateSearch(self) else try self.validateAuthority(true);
        return result;
    }
    fn prepareSearch(self: *@This(), owned: std.mem.Allocator, request: *cypher.rpc.Request) !void {
        const parameters = try cypher.wire.parameter(owned, request.search orelse return error.InvalidQueryRequest);
        var json = try std.json.parseFromSliceLeaky(std.json.Value, owned, try std.json.Stringify.valueAlloc(owned, parameters, .{}), .{});
        if (json != .object) return error.InvalidQueryRequest;
        // `text` is the search text; `query` keeps that meaning when it is a
        // string and otherwise passes through as the membership query AST.
        const search_text = if (json.object.get("text")) |text| blk: {
            if (json.object.get("query")) |query| if (query == .string) return error.InvalidQueryRequest;
            _ = json.object.swapRemove("text");
            break :blk text;
        } else if (json.object.get("query")) |query| blk: {
            if (query != .string) break :blk null;
            _ = json.object.swapRemove("query");
            break :blk query;
        } else null;
        if (search_text) |query| {
            if (query != .string) return error.InvalidQueryRequest;
            const mode = json.object.get("mode") orelse std.json.Value{ .string = "text" };
            _ = json.object.swapRemove("mode");
            if (mode != .string) return error.InvalidQueryRequest;
            if (std.mem.eql(u8, mode.string, "text") or std.mem.eql(u8, mode.string, "hybrid")) {
                var text: std.json.ObjectMap = .empty;
                try text.put(owned, "query", query);
                try json.object.put(owned, "full_text_search", .{ .object = text });
            }
            if (std.mem.eql(u8, mode.string, "semantic") or std.mem.eql(u8, mode.string, "hybrid")) try json.object.put(owned, "semantic_search", query) else if (!std.mem.eql(u8, mode.string, "text")) return error.InvalidQueryRequest;
        }
        const binding = for (self.index_catalogs) |*table| {
            if (std.mem.eql(u8, table.physical_name, request.table)) break table;
        } else return error.CatalogGenerationChanged;
        if (self.search_reads == null) self.search_reads = .init(self.attribution_allocator orelse return error.CypherSearchPreparationRequired);
        var parsed = try self.search_reads.?.prepare(
            self.server,
            owned,
            binding,
            self.identity.*,
            try self.context.platformDeadline(),
            local.storage_db_types.SearchRequest.DerivedRelease.init(self, validateSearch),
            try std.json.Stringify.valueAlloc(owned, json, .{}),
        );
        defer parsed.deinit(owned);
        request.prepared_search_json = try local.api_local_query_contract.encodeQueryRequest(owned, parsed.req);
        for (try local.api_query.resolvedIndexNames(owned, parsed.req) orelse &.{}) |name| {
            if (self.attribution_sink) |sink| try sink.record(sink.ptr, name) else {
                const attribution = self.attribution_allocator orelse return error.CypherSearchPreparationRequired;
                if (!self.resolved_search_indexes.contains(name)) try self.resolved_search_indexes.put(attribution, try attribution.dupe(u8, name), {});
            }
        }
    }
};
const Metadata = struct {
    context: operation.RequestContext,
    fn backend(self: *@This()) cypher.backend.Backend {
        return .{ .ptr = self, .vtable = &.{ .bind = bind, .checkpoint = checkpoint, .scan = scan, .get = get, .expand = expand } };
    }
    fn bind(ptr: *anyopaque, _: std.mem.Allocator, _: cypher.catalog.Graph) !void {
        try checkpoint(ptr);
    }
    fn checkpoint(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.context.ensureActive();
    }
    fn scan(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: ?[]const u8, _: usize) !cypher.backend.Page(*const cypher.value.Node) {
        return error.CypherSnapshotRequired;
    }
    fn get(_: *anyopaque, _: std.mem.Allocator, _: cypher.value.Identity) !?*const cypher.value.Node {
        return error.CypherSnapshotRequired;
    }
    fn expand(_: *anyopaque, _: std.mem.Allocator, _: cypher.catalog.Relationship, _: cypher.value.Identity, _: cypher.ast.Direction, _: ?[]const u8, _: usize) !cypher.backend.Page(*const cypher.value.Relationship) {
        return error.CypherSnapshotRequired;
    }
};
pub fn httpStatus(err: anyerror) u16 {
    return switch (err) {
        error.Forbidden, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => 403,
        error.CatalogNotFound, error.TableNotFound, error.IndexNotFound => 404,
        error.GraphCycle, error.CatalogGenerationChanged, error.SchemaVersionChanged, error.RowPolicyCatalogChanged, error.CypherTransactionConflict, error.CypherWriteRequestAlreadyUsed => 409,
        error.GraphConstraintCapacity, error.GraphConstraintNotReady, error.GraphConstraintBusy => 503,
        error.UnknownGroup, error.SessionLeaseLost => 503,
        error.StorageOwnerAdmissionPending, error.CatalogRoutingSnapshotTimeout, error.DocIdentityNamespaceMismatch, error.IndexRebuilding, error.PrivacyPending, error.PrivacyStale, error.PrivacyPublicationPending, error.PrivacyInspectionFailed, error.PrivacyReadFenceUnavailable, error.EnrichmentRetryInProgress, error.CypherSnapshotRequired, error.CypherSnapshotNotReady, error.ReadUnavailable, error.NotLeader, error.LeaderUnavailable, error.ReadIndexTimeout, error.TopologyChanged, error.StorageReadTemporarilyUnavailable, error.StorageBusy, error.RetainedReadRestartRequired, error.GroupLeaderUnavailable, error.Backpressured, error.ConnectionResetByPeer, error.ConnectionRefused, error.ConnectionTimedOut, error.Timeout => 503,
        error.OutOfMemory, error.CypherResponseTooLarge, error.CypherMemoryBudgetExceeded, error.CypherAnchorBudgetExceeded, error.CypherEdgeBudgetExceeded, error.CypherStateBudgetExceeded, error.SqlWriteCapacityUnavailable, error.SessionLimitExceeded => 429,
        error.SessionRecordTooLarge, error.TransactionTooLarge => 413,
        error.DeadlineExceeded => 408,
        error.Canceled => 499,
        else => 400,
    };
}

/// Stable codes remain machine-readable; these messages explain the action
/// available to the query editor without exposing owner or policy internals.
pub fn errorMessage(err: anyerror, outcome: WriteOutcome) []const u8 {
    if (outcome == .unknown)
        return "The write outcome is unknown. Check its transaction status before submitting another write; do not replay this statement.";
    if (outcome == .committed)
        return "The write committed, but its response could not be delivered completely. Check its transaction status; do not replay this statement.";
    return switch (err) {
        error.SessionRecordTooLarge, error.TransactionTooLarge => "The graph write exceeds transaction capacity. Reduce the size of the write set.",
        error.CypherWriteRequestAlreadyUsed => "This write request ID has already been admitted. Check its transaction status instead of replaying the statement.",
        error.Forbidden, error.RowPolicyDenied, error.RowPolicyAuthenticationRequired => "The current principal cannot execute this query against the graph or its mapped tables.",
        error.CatalogNotFound => "This graph no longer exists. Refresh the graph catalog and select an available graph.",
        error.TableNotFound, error.IndexNotFound => "A mapped table or graph index is unavailable. Refresh the graph definition and check its mappings.",
        error.CatalogGenerationChanged, error.SchemaVersionChanged, error.RowPolicyCatalogChanged => "The graph catalog, table schema, or row policy changed during execution. Refresh the graph and run a new query.",
        error.GraphCycle => "The relationship changes would create a cycle.",
        error.GraphConstraintCapacity => "Graph validation exceeded its work budget.",
        error.GraphConstraintNotReady, error.GraphConstraintBusy => "Graph validation is temporarily unavailable.",
        error.CypherTransactionConflict => "The write was aborted because its read set changed. Run a new statement with a new write request ID.",
        error.UnknownGroup => "A graph shard is temporarily unavailable. Check graph readiness and try again after its replicas become available.",
        error.SessionLeaseLost => "The transaction receipt changed during execution. Check its status and try again.",
        error.StorageOwnerAdmissionPending, error.CatalogRoutingSnapshotTimeout, error.DocIdentityNamespaceMismatch, error.IndexRebuilding, error.PrivacyPending, error.PrivacyStale, error.PrivacyPublicationPending, error.PrivacyInspectionFailed, error.PrivacyReadFenceUnavailable, error.EnrichmentRetryInProgress, error.CypherSnapshotRequired, error.CypherSnapshotNotReady, error.ReadUnavailable, error.NotLeader, error.LeaderUnavailable, error.ReadIndexTimeout, error.TopologyChanged, error.StorageReadTemporarilyUnavailable, error.StorageBusy, error.RetainedReadRestartRequired, error.GroupLeaderUnavailable, error.Backpressured, error.ConnectionResetByPeer, error.ConnectionRefused, error.ConnectionTimedOut, error.Timeout => "A coherent graph read is temporarily unavailable. Check graph readiness and try again after the owners become available.",
        error.CypherValueDepthExceeded => "A computed or input value exceeds 64 nesting levels. Reduce nested list or map construction.",
        error.CypherResponseTooLarge => "The result exceeds the response limit. Reduce RETURN data or add a smaller LIMIT.",
        error.OutOfMemory, error.CypherMemoryBudgetExceeded, error.CypherAnchorBudgetExceeded, error.CypherEdgeBudgetExceeded, error.CypherStateBudgetExceeded => "The query exceeded its execution budget. Narrow the starting nodes, bound path lengths, or reduce intermediate results.",
        error.SqlWriteCapacityUnavailable, error.SessionLimitExceeded => "Write capacity is temporarily unavailable. Wait for active transactions to finish before submitting a new write.",
        error.DeadlineExceeded => "The query exceeded its deadline. Narrow the query or increase the allowed deadline.",
        error.Canceled => "The query was canceled.",
        error.MissingCypherParameter, error.InvalidCypherParameters => "Provide every query parameter using the supported parameter object or typed parameter format.",
        else => @errorName(err),
    };
}

test "Cypher reports unmounted shards and changing receipts as unavailable" {
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.UnknownGroup));
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.SessionLeaseLost));
}

test "Cypher write releases retained owner reads before commit and cleanup is idempotent" {
    const Fixture = struct {
        releases: usize = 0,
        fn invoke(_: *anyopaque, _: std.mem.Allocator, _: []const u8) ![]u8 {
            return error.TestUnexpectedResult;
        }
        fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.releases += 1;
        }
    };
    var fixture: Fixture = .{};
    var read: ?port.GraphRead = .{ .ptr = &fixture, .vtable = &.{ .invoke = Fixture.invoke, .release = Fixture.release } };
    var channel: AuthorityChannel = undefined;
    channel.read = &read.?;
    channel.read_owner = &read;
    AuthorityChannel.releaseRead(&channel);
    AuthorityChannel.releaseRead(&channel);
    try std.testing.expect(read == null);
    try std.testing.expect(channel.read == null);
    try std.testing.expectEqual(@as(usize, 1), fixture.releases);
}

test "graph admission batches distinct tables before resolving label aliases" {
    const Fake = struct {
        state: domain.State,
        resolutions: usize = 0,
        fn call(ptr: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, request: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return switch (request) {
                .read => std.json.Stringify.valueAlloc(a, self.state, .{}),
                .policy_publication_status => a.dupe(u8, "null"),
                .resolve_many => |input| resolve: {
                    self.resolutions += 1;
                    try std.testing.expectEqual(@as(usize, 2), input.targets.len);
                    try std.testing.expect(input.include_query_definitions);
                    const tables = try a.alloc(?domain.ResolvedTable, input.targets.len);
                    for (input.targets, tables, 0..) |target, *out, index| {
                        try std.testing.expectEqualStrings(if (index == 0) "docs" else "other", target.table);
                        out.* = .{ .table_id = index + 7, .name = target.table, .query_definition = .{ .table_id = index + 7, .schema_json = "{\"version\":1,\"storage_mode\":\"document\",\"default_type\":\"Document\",\"document_schemas\":{\"Document\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"string\"}}}}}}", .read_schema_json = "", .indexes_json = "{}" } };
                    }
                    break :resolve std.json.Stringify.valueAlloc(a, domain.ResolvedMany{ .revision = 1, .tables = tables }, .{});
                },
                else => error.TestUnexpectedResult,
            };
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Label = @typeInfo(@FieldType(cypher.catalog.Definition, "labels")).pointer.child;
    const labels = try a.alloc(Label, 64);
    const bindings = try a.alloc(domain.GraphTableBinding, labels.len);
    for (labels, bindings, 0..) |*label, *binding, index| {
        const table = if (index % 2 == 0) "docs" else "other";
        label.* = .{ .name = try std.fmt.allocPrint(a, "D{d}", .{index}), .table = .{ .string = table } };
        binding.* = .{ .label_index = @intCast(index), .table_id = index % 2 + 7, .storage_name = table };
    }
    const resources = try a.alloc(domain.Resource, 1);
    resources[0] = .{ .kind = .graph, .id = 1, .name = "g", .source_json = try std.json.Stringify.valueAlloc(a, cypher.catalog.Definition{ .labels = labels }, .{}), .graph_tables = bindings };
    var fake: Fake = .{ .state = .{ .revision = 1, .resources = resources } };
    var server = server_mod.ApiHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.call, .supports_query_definitions = true } }, null, null);
    defer server.deinit();
    var identity: ?server_mod.AuthenticatedIdentity = null;
    var diagnostic: cypher.compiler.Diagnostic = .{};
    var outcome: WriteOutcome = .not_started;
    const result = try execute(std.testing.allocator, &server, &identity, .{}, "g", "{\"query\":\"RETURN 1\"}", &diagnostic, &outcome);
    defer std.testing.allocator.free(result);
    try std.testing.expectEqual(@as(usize, 1), fake.resolutions);
    // Every alias still checks its captured immutable table identity.
    bindings[63].table_id = 99;
    try std.testing.expectError(error.CatalogGenerationChanged, execute(std.testing.allocator, &server, &identity, .{}, "g", "{\"query\":\"RETURN 1\"}", &diagnostic, &outcome));
}

test "Cypher context footprint admits only a primary node MATCH" {
    const a = std.testing.allocator;
    for ([_]struct { []const u8, bool }{
        .{ "MATCH (o:Org) RETURN o", true },
        .{ "MATCH (o:Org) WHERE o.org = $org RETURN o", true },
        .{ "MATCH (o:Org) WHERE o._artifacts = $org RETURN o", false },
        .{ "MATCH (o:Org) WHERE EXISTS { MATCH(p:Other) RETURN p } RETURN o", false },
        .{ "MATCH (o:Org)-[:KNOWS]->(p:Org) RETURN p", false },
        .{ "MATCH (o:Org), (p:Org) RETURN o", false },
        .{ "MATCH (o) RETURN o", false },
        .{ "MATCH (o:Org) RETURN o.org", false },
        .{ "MATCH (o:Org) RETURN o UNION MATCH (o:Other) RETURN o", false },
    }) |case| {
        var diagnostic: cypher.compiler.Diagnostic = .{};
        var compiled = try cypher.compiler.compile(a, case[0], .{}, &diagnostic);
        defer compiled.deinit();
        try std.testing.expectEqual(case[1], primaryMatch(compiled.query));
    }
    const table: local.sql_catalog.Table = .{ .id = 7, .physical_name = "docs", .schema_version = 1, .columns = &.{} };
    const source: ContextSource = .{ .source_id = 7, .source_name = "docs" };
    var read: port.GraphTable = .{ .table_id = 7, .name = "docs", .schema_version = 1 };
    try std.testing.expect(!primaryRead(source, &.{table}, &.{read}));
    read.indexes = &.{"generated"};
    try std.testing.expect(!primaryRead(source, &.{table}, &.{read}));
    read.indexes = &.{};
    try std.testing.expect(primaryRead(source, &.{table}, &.{read}));
    try std.testing.expect(!primaryRead(source, &.{table}, &.{ read, read }));
    try std.testing.expect(!primaryRead(.{ .source_id = 99, .source_name = "docs" }, &.{table}, &.{read}));
    try std.testing.expect(!primaryRead(.{ .source_id = 7, .source_name = "other" }, &.{table}, &.{read}));
}

test "Cypher context footprint requires bounded names, ordered sources and complete identities" {
    const valid: ContextFootprint = .{ .graph_id = 1, .graph_revision = 2, .sources = &.{ 7, 8 }, .binding_digest = @splat(1) };
    const name_bytes: [256]u8 = @splat('g');
    try valid.validate(name_bytes[0..255]);
    for ([_][]const u8{ "", "\xff", &name_bytes }) |name| try std.testing.expectError(error.InvalidDependencyState, valid.validate(name));
    var invalid = valid;
    var too_many: [65]u64 = undefined;
    for (&too_many, 1..) |*id, index| id.* = index;
    for ([_][]const u64{ &.{}, &.{0}, &.{ 2, 2 }, &.{ 7, 2 }, &too_many }) |sources| {
        invalid.sources = sources;
        try std.testing.expectError(error.InvalidDependencyState, invalid.validate("g"));
    }
    invalid = valid;
    invalid.graph_revision = 0;
    try std.testing.expectError(error.InvalidDependencyState, invalid.validate("g"));
    invalid = valid;
    invalid.graph_id = 0;
    try std.testing.expectError(error.InvalidDependencyState, invalid.validate("g"));
    invalid = valid;
    invalid.binding_digest = @splat(0);
    try std.testing.expectError(error.InvalidDependencyState, invalid.validate("g"));
}

test "Cypher context footprint rechecks empty reads, graph grants, aliases and table incarnations" {
    const Fake = struct {
        graph: domain.Resource,
        indexes: []const u8,
        revision: u64 = 7,
        source_revision: ?u64 = null,
        incarnation: ?[16]u8 = @as([16]u8, @splat(3)),
        other_id: u64 = 2,
        binding_reads: usize = 0,
        opens: usize = 0,
        releases: usize = 0,
        scans: usize = 0,
        fn call(ptr: *anyopaque, a: std.mem.Allocator, _: operation.RequestContext, request: @import("../system_catalog/server_call.zig").Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return switch (request) {
                .read => std.json.Stringify.valueAlloc(a, domain.State{ .revision = self.revision, .resources = &.{self.graph} }, .{}),
                .policy_publication_status => a.dupe(u8, "null"),
                .resolve_many => |input| resolve: {
                    self.binding_reads += 1;
                    if (input.expected_revision) |expected| if (expected != self.revision) return error.CatalogGenerationChanged;
                    try std.testing.expectEqual(@as(usize, 2), input.targets.len);
                    const tables = try a.alloc(?domain.ResolvedTable, input.targets.len);
                    for (input.targets, tables) |target, *out| {
                        const docs = std.mem.eql(u8, target.table, "docs");
                        const id: u64 = if (docs) 42 else self.other_id;
                        out.* = .{ .table_id = id, .name = target.table, .query_definition = if (input.include_query_definitions) .{
                            .table_id = id,
                            .schema_json = "{\"version\":1,\"storage_mode\":\"document\",\"default_type\":\"Document\",\"document_schemas\":{\"Document\":{\"schema\":{\"type\":\"object\",\"properties\":{\"org\":{\"type\":\"string\"}}}}}}",
                            .read_schema_json = "",
                            .indexes_json = if (docs) self.indexes else "{}",
                        } else null };
                    }
                    var reply: domain.ResolvedMany = .{ .revision = self.revision, .tables = tables };
                    if (input.include_source_epoch) {
                        if (self.incarnation) |epoch| reply.source_epoch = .{ .incarnation = epoch, .revision = self.source_revision orelse self.revision };
                    }
                    break :resolve std.json.Stringify.valueAlloc(a, reply, .{});
                },
                else => error.TestUnexpectedResult,
            };
        }
        fn open(ptr: *anyopaque, _: std.mem.Allocator, input: port.GraphStatement) !port.GraphRead {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(usize, 1), input.tables.len);
            try std.testing.expectEqualStrings("docs", input.tables[0].name);
            try std.testing.expectEqual(@as(usize, 0), input.tables[0].indexes.?.len);
            self.opens += 1;
            return .{ .ptr = self, .vtable = &.{ .invoke = undefined, .invoke_typed = invoke, .release = release } };
        }
        fn invoke(ptr: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, request: cypher.rpc.Request) !cypher.rpc.Reply {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (request.operation == .scan) {
                try std.testing.expectEqualStrings("docs", request.table);
                self.scans += 1;
            }
            return .{};
        }
        fn release(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.releases += 1;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const aliases = local.api_index_metadata.aliases;
    const base = "{\"g1\":{\"type\":\"graph\",\"_index_incarnation\":41},\"g2\":{\"type\":\"graph\",\"_index_incarnation\":42}}";
    const ready = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"complete\":true}", .{});
    const first = try aliases.put(a, base, "live", .{ .index = "g1", .idempotency_key = "1" }, ready, 1);
    const second = try aliases.put(a, first, "live", .{ .index = "g2", .expected_index = "g1", .idempotency_key = "2" }, ready, 2);
    var fake: Fake = .{
        .graph = .{
            .kind = .graph,
            .id = 7,
            .graph_revision = 5,
            .name = "knowledge",
            .source_json = "{\"labels\":[{\"name\":\"Org\",\"table\":\"docs\"},{\"name\":\"Other\",\"table\":\"other\"},{\"name\":\"Same\",\"table\":\"docs\"}],\"relationships\":[{\"name\":\"KNOWS\",\"index\":\"live\",\"source_label\":\"Org\",\"target_label\":\"Org\",\"stored_type\":\"knows\"}]}",
            .graph_tables = &.{
                .{ .label_index = 0, .table_id = 42, .storage_name = "docs" },
                .{ .label_index = 1, .table_id = 2, .storage_name = "other" },
                .{ .label_index = 2, .table_id = 42, .storage_name = "docs" },
            },
            .graph_indexes = &.{.{ .mapping_index = 0, .identity = (try @import("../system_catalog/graph_bindings.zig").indexIdentity(a, first, "live")).? }},
        },
        .indexes = first,
    };
    const alloc = std.testing.allocator;
    var server = server_mod.ApiHttpServer.init(alloc, .{}, .{ .ptr = &fake, .vtable = &.{ .status = undefined, .system_catalog = Fake.call, .supports_query_definitions = true } }, .{ .ptr = &fake, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .open_cypher_statement = Fake.open } }, null);
    defer server.deinit();
    var identity: ?server_mod.AuthenticatedIdentity = try server_mod.cloneAuthenticatedIdentity(alloc, "writer", "", &.{
        .{ .resource_type = .graph, .resource = @constCast("knowledge"), .type = .read },
        .{ .resource_type = .table, .resource = @constCast("docs"), .type = .read },
        .{ .resource_type = .table, .resource = @constCast("other"), .type = .read },
    }, &.{}, "{}", &.{});
    defer identity.?.deinit(alloc);
    var diagnostic: cypher.compiler.Diagnostic = .{};
    const query = "{\"query\":\"MATCH (o:Org) RETURN o\"}";
    const source: ContextSource = .{ .source_id = 42, .source_name = "docs" };
    const result = try executeForContext(alloc, alloc, &server, &identity, .{}, "knowledge", query, source, &diagnostic);
    defer alloc.free(result.body);
    const proof = result.footprint orelse return error.TestUnexpectedResult;
    defer alloc.free(proof.sources);
    try std.testing.expectEqual(@as(u64, 7), proof.graph_id);
    try std.testing.expectEqual(@as(u64, 5), proof.graph_revision);
    try std.testing.expectEqualSlices(u64, &.{ 2, 42 }, proof.sources);
    try std.testing.expect(fake.scans > 0 and fake.opens == fake.releases);
    // An independent consumer is allowed after an unrelated catalog edit.
    fake.revision += 1;
    var consumer = identity;
    try verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", proof);
    {
        // A document can contain unrelated SQL selectors and repeat a graph
        // label. Request definitions for just the unique graph sources and
        // consume the reverse bindings in graph order, not storage order.
        const t = std.testing;
        const selection = try GraphSelection.read(a, &server, .{}, "knowledge");
        const forward = try selection.resolve(a, &server, .{}, true);
        var definitions: ContextDefinitions = .{};
        try definitions.select(a, "docs", 42);
        try definitions.select(a, "other", 2);
        try definitions.select(a, "docs", 42);
        var ids: [ContextDefinitions.max_tables]u64 = undefined;
        try t.expectEqualSlices(u64, &.{}, definitions.ids(&.{"memberships"}, &ids));
        try t.expectEqualSlices(u64, &.{ 2, 42 }, definitions.ids(&.{ "other", "memberships", "docs" }, &ids));
        const names: []const []const u8 = &.{ "other", "docs" };
        var storage = [_]?domain.ResolvedTable{ forward.tables[1], forward.tables[0] };
        // The reverse catalog uses scoped resource keys, including in the
        // default namespace. A raw physical name cannot prove that binding.
        const docs_resource = try selection.targets[0].resourceNameAlloc(a);
        const other_resource = try selection.targets[1].resourceNameAlloc(a);
        var reverse: domain.ResolvedMany = .{
            .revision = forward.revision,
            .source_epoch = forward.source_epoch,
            .tables = &.{},
            .logical_names = &.{ other_resource, docs_resource },
            .storage_tables = &storage,
        };
        try definitions.observe(names, reverse);
        const before = fake.binding_reads;
        try verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions);
        consumer.?.permissions = identity.?.permissions[0..2];
        try t.expectError(error.Forbidden, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        consumer = identity;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{ .bound_catalog_incarnation = @as([16]u8, @splat(4)) }, "knowledge", proof, &definitions));
        storage[1].?.query_definition.?.indexes_json = second;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        storage[1] = forward.tables[0];
        storage[1].?.table_id += 1;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        storage[1] = forward.tables[0];
        const entry = definitions.entries.getPtr("docs").?;
        entry.logical = "docs";
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        entry.logical = try (domain.Target{ .table = "rebound" }).resourceNameAlloc(a);
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        reverse.source_epoch.?.revision += 1;
        try t.expectError(error.CatalogGenerationChanged, definitions.observe(names, reverse));
        try t.expectEqual(before, fake.binding_reads);
        // An unadopted reverse name needs a forward check. A changed source
        // epoch invalidates even byte-identical tables in the same catalog.
        entry.logical = null;
        try verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions);
        fake.source_revision = fake.revision + 1;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        fake.source_revision = null;
        // A newer graph lookup cannot borrow an older policy decision.
        // Reject before attempting an unrestricted forward refresh.
        entry.logical = docs_resource;
        fake.revision += 1;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &definitions));
        try t.expectEqual(before + 2, fake.binding_reads);
        // A separate document may establish a fresh policy cut after that
        // edit. Its first page need not have projected any graph definitions.
        var fresh: ContextDefinitions = .{};
        var page: domain.ResolvedMany = .{
            .revision = fake.revision,
            .tables = &.{},
            .logical_names = &.{null},
            .storage_tables = &.{.{ .table_id = 11, .name = "memberships" }},
        };
        try t.expectError(error.CatalogGenerationChanged, fresh.observe(&.{"memberships"}, page));
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &fresh));
        page.source_epoch = .{ .incarnation = fake.incarnation.?, .revision = fake.revision };
        try fresh.observe(&.{"memberships"}, page);
        try verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &fresh);
        fake.source_revision = fake.revision + 1;
        try t.expectError(error.CatalogGenerationChanged, verifyContextFootprintAt(alloc, &server, &consumer, .{}, "knowledge", proof, &fresh));
        fake.source_revision = null;
        try t.expectEqual(before + 4, fake.binding_reads);
    }
    var incomplete = proof;
    incomplete.sources = &.{42};
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", incomplete));
    incomplete = proof;
    incomplete.binding_digest[0] ^= 1;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", incomplete));
    consumer.?.permissions = identity.?.permissions[1..];
    try std.testing.expectError(error.Forbidden, verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", proof));
    consumer.?.permissions = identity.?.permissions[0..2];
    try std.testing.expectError(error.Forbidden, verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", proof));
    consumer = null;
    try std.testing.expectError(error.Forbidden, verifyContextFootprint(alloc, &server, &consumer, .{}, "knowledge", proof));
    // Auth-disabled generation remains available even when the catalog can
    // attest the source. It cannot grant any authenticated reader access.
    const prior_scans = fake.scans;
    const anonymous = try executeForContext(alloc, alloc, &server, &consumer, .{}, "knowledge", query, source, &diagnostic);
    defer alloc.free(anonymous.body);
    try std.testing.expect(anonymous.body.len != 0 and fake.scans > prior_scans);
    try std.testing.expect(anonymous.footprint == null);
    fake.indexes = second;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    fake.indexes = first;
    fake.graph.id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    fake.graph.id -= 1;
    fake.graph.graph_revision += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    fake.graph.graph_revision -= 1;
    fake.other_id += 1;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    fake.other_id -= 1;
    fake.incarnation = @as([16]u8, @splat(4));
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    try std.testing.expectError(error.CatalogGenerationChanged, executeForContext(alloc, alloc, &server, &identity, .{ .bound_catalog_incarnation = @as([16]u8, @splat(3)) }, "knowledge", query, source, &diagnostic));
    // An older metadata reader cannot prove the original catalog incarnation.
    fake.incarnation = null;
    try std.testing.expectError(error.CatalogGenerationChanged, verifyContextFootprint(alloc, &server, &identity, .{}, "knowledge", proof));
    const unsupported = try executeForContext(alloc, alloc, &server, &identity, .{}, "knowledge", query, source, &diagnostic);
    defer alloc.free(unsupported.body);
    try std.testing.expect(unsupported.footprint == null);
    try std.testing.expectEqual(fake.opens, fake.releases);
}

test "graph admission batches SQL operation guards from completed authority checks" {
    const Fixture = struct {
        completed: u64 = 0,
        calls: usize = 0,
        fn guard(ptr: *anyopaque, _: std.mem.Allocator) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.io.sleep(.fromMilliseconds(20), .awake);
            self.calls += 1;
            self.completed = @import("antfly_platform").time.monotonicNs();
        }
    };
    var fixture: Fixture = .{};
    var server = server_mod.ApiHttpServer.init(std.testing.allocator, .{}, .{ .ptr = &fixture, .vtable = &.{ .status = undefined } }, null, null);
    defer server.deinit();
    var identity: ?server_mod.AuthenticatedIdentity = null;
    var channel: AuthorityChannel = .{ .server = &server, .identity = &identity, .context = .{}, .name = "g", .record_id = 1, .tables = &.{}, .writes = false, .catalog_guard = .{ .ptr = &fixture, .call = Fixture.guard } };
    try channel.validateAuthority(true);
    // Metadata latency cannot immediately expire the completed page guard.
    try std.testing.expect(channel.last_authority_check.? >= fixture.completed);
    channel.guarded_operation = true;
    try channel.validateAuthority(true);
    channel.guarded_operation = false;
    try channel.validateAuthority(true);
    try std.testing.expect(fixture.calls >= 2);
    try std.testing.expect(channel.last_authority_check.? >= fixture.completed);
}

test "Cypher SEARCH checks graph authority across semantic planning and typed and JSON owner delivery" {
    const metadata_api = @import("../metadata/api.zig");
    const Scenario = enum { allowed, planning, before_owner, revoked, canceled, denied, unavailable };
    const Fixture = struct {
        scenario: Scenario,
        guards: u32 = 0,
        snapshots: u32 = 0,
        dispatches: u32 = 0,
        revoked: bool = false,
        stopped: bool = false,

        fn guard(ptr: *anyopaque, _: std.mem.Allocator) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.guards += 1;
            if (self.revoked or (self.scenario == .before_owner and self.guards == 2)) return error.Forbidden;
        }
        fn canceled(ptr: *const anyopaque) bool {
            const self: *const @This() = @ptrCast(@alignCast(ptr));
            return self.stopped;
        }
        fn snapshot(ptr: *anyopaque) !metadata_api.AdminSnapshot {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.snapshots += 1;
            self.revoked = true;
            return error.MetadataUnavailable;
        }
        fn freeSnapshot(_: *anyopaque, _: *metadata_api.AdminSnapshot) void {}
        fn dispatch(self: *@This(), request: cypher.rpc.Request) !void {
            try std.testing.expect(request.operation == .search and request.prepared_search_json.len != 0);
            self.dispatches += 1;
            switch (self.scenario) {
                .allowed => {},
                .planning, .before_owner => return error.TestUnexpectedResult,
                .revoked => self.revoked = true,
                .canceled => self.stopped = true,
                .denied => {
                    self.stopped = true;
                    return error.RowPolicyDenied;
                },
                .unavailable => {
                    self.revoked = true;
                    return error.StorageReadTemporarilyUnavailable;
                },
            }
        }
        fn invoke(ptr: *anyopaque, a: std.mem.Allocator, body: []const u8) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var decoded = try record_reader.parseFromSlice(cypher.rpc.Request, a, body, .{});
            defer decoded.deinit();
            try self.dispatch(decoded.value);
            return a.dupe(u8, "{}");
        }
        fn typed(ptr: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, request: cypher.rpc.Request) !cypher.rpc.Reply {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.dispatch(request);
            return .{};
        }
        fn release(_: *anyopaque) void {}
        fn run(self: *@This(), use_typed: bool) !void {
            const a = std.testing.allocator;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var server = server_mod.ApiHttpServer.init(a, .{}, .{ .ptr = self, .vtable = &.{ .status = undefined, .admin_snapshot = snapshot, .free_admin_snapshot = freeSnapshot } }, null, null);
            defer server.deinit();
            var identity: ?server_mod.AuthenticatedIdentity = null;
            var owner: port.GraphRead = .{ .ptr = self, .vtable = &.{ .invoke = invoke, .invoke_typed = typed, .release = release } };
            var channel: AuthorityChannel = .{
                .server = &server,
                .identity = &identity,
                .context = .{ .cancellation = .{ .ptr = self, .is_cancelled_fn = canceled } },
                .name = "g",
                .record_id = 1,
                .tables = &.{},
                .index_catalogs = &.{.{ .id = 7, .physical_name = "docs", .schema_version = 1, .columns = &.{} }},
                .attribution_allocator = arena.allocator(),
                .writes = false,
                .read = &owner,
                .guarded_operation = true,
                .catalog_guard = .{ .ptr = self, .call = guard },
            };
            const parameters = if (self.scenario == .planning)
                \\{"type":"map","value":{"text":{"type":"string","value":"needle"},"mode":{"type":"string","value":"hybrid"},"indexes":{"type":"list","value":[{"type":"string","value":"vectors"}]}}}
            else
                \\{"type":"map","value":{"text":{"type":"string","value":"needle"}}}
            ;
            const request: cypher.rpc.Request = .{
                .operation = .search,
                .graph_incarnation = 1,
                .graph_revision = 1,
                .table = "docs",
                .search = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), parameters, .{}),
            };
            if (use_typed) {
                _ = try AuthorityChannel.invokeTyped(&channel, arena.allocator(), request);
            } else {
                const response = try AuthorityChannel.invoke(&channel, a, try std.json.Stringify.valueAlloc(arena.allocator(), request, .{}));
                a.free(response);
            }
        }
    };
    for ([_]bool{ true, false }) |use_typed| {
        for (std.enums.values(Scenario)) |scenario| {
            var fixture = Fixture{ .scenario = scenario };
            const outcome = fixture.run(use_typed);
            switch (scenario) {
                .allowed => try outcome,
                .planning, .before_owner, .revoked, .unavailable => try std.testing.expectError(error.Forbidden, outcome),
                .canceled => try std.testing.expectError(error.Canceled, outcome),
                .denied => try std.testing.expectError(error.RowPolicyDenied, outcome),
            }
            try std.testing.expectEqual(@as(u32, @intFromBool(scenario == .planning)), fixture.snapshots);
            try std.testing.expectEqual(@as(u32, @intFromBool(scenario != .planning and scenario != .before_owner)), fixture.dispatches);
        }
    }
}

test "graph privacy availability retains retryable HTTP outcomes" {
    for ([_]anyerror{ error.StorageOwnerAdmissionPending, error.CatalogRoutingSnapshotTimeout, error.DocIdentityNamespaceMismatch, error.IndexRebuilding, error.PrivacyPending, error.PrivacyStale, error.PrivacyPublicationPending, error.PrivacyInspectionFailed, error.PrivacyReadFenceUnavailable }) |err| {
        try std.testing.expectEqual(@as(u16, 503), httpStatus(err));
        try std.testing.expect(std.mem.indexOf(u8, errorMessage(err, .not_started), "temporarily unavailable") != null);
    }
}

test "graph readiness failures remain retryable after topology refresh is exhausted" {
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.StorageOwnerAdmissionPending));
    try std.testing.expect(std.mem.indexOf(u8, errorMessage(error.StorageOwnerAdmissionPending, .not_started), "temporarily unavailable") != null);
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.CatalogRoutingSnapshotTimeout));
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.TopologyChanged));
    try std.testing.expectEqual(@as(u16, 503), httpStatus(error.DocIdentityNamespaceMismatch));
}

test "every function the reason prompt offers exists in the Cypher catalogue" {
    for (@import("agent_reason.zig").functions) |name| {
        if (cypher.functions.lookup(name) == null) {
            std.debug.print("reason prompt names unknown function {s}\n", .{name});
            return error.TestUnexpectedResult;
        }
    }
}
